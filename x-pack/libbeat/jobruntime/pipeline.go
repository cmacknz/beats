// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.opentelemetry.io/collector/consumer"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/otel/otelconsumer"
	"github.com/elastic/beats/v7/libbeat/publisher/processing"
)

// pipeline is a beat.PipelineConnector that hands events straight to an
// OpenTelemetry consumer. It replaces the publisher pipeline (queue, output
// workers, reaper) for one bounded run:
//
//   - Every client applies the same processing as a Filebeat pipeline
//     client: the Supporter's builtin fields and the input's processors,
//     fields, tags, index and pipeline settings.
//   - Each client sends its events in order, one batch at a time, through
//     ConsumeLogs. A nil return is the ACK. The consumer must not return
//     before the data is persisted (the Elasticsearch exporter with
//     sending_queue.wait_for_result: true).
//   - A failed batch fails the run: its events and everything queued after
//     it are never ACKed, so no cursor moves past them and the next run
//     sends them again.
//
// It is the transport half of the bounded run contract: drain reports
// whether every published event was ACKed.
type pipeline struct {
	info     beat.Info
	support  processing.Supporter
	consumer consumer.Logs
	decorate func(context.Context) context.Context
	maxBatch int
	maxQueue int

	// sendCtx bounds every ConsumeLogs call. Cancelling it abandons the
	// batches still queued.
	sendCtx    context.Context
	cancelSend context.CancelFunc
	// onFailure is called once, on the first failed batch, so the runtime
	// can stop the input early.
	onFailure func(error)

	mu      sync.Mutex
	clients []*client
	stopped bool // the run was cancelled: no client accepts events any more
	stats   pipelineStats
	failErr error
	failed  sync.Once
	// changed is poked whenever events are ACKed or abandoned or a batch
	// fails, for waitAcked.
	changed chan struct{}
}

type pipelineStats struct {
	published int64 // events handed to the consumer queue
	dropped   int64 // events dropped by processors
	acked     int64
	abandoned int64 // published events that were never ACKed
}

func newPipeline(info beat.Info, support processing.Supporter, next consumer.Logs, decorate func(context.Context) context.Context, onFailure func(error)) *pipeline {
	ctx, cancel := context.WithCancel(context.Background())
	return &pipeline{
		info:       info,
		support:    support,
		consumer:   next,
		decorate:   decorate,
		maxBatch:   1600,
		maxQueue:   3200,
		sendCtx:    ctx,
		cancelSend: cancel,
		onFailure:  onFailure,
		changed:    make(chan struct{}, 1),
	}
}

func (p *pipeline) Connect() (beat.Client, error) { return p.ConnectWith(beat.ClientConfig{}) }

func (p *pipeline) ConnectWith(cfg beat.ClientConfig) (beat.Client, error) {
	proc, err := p.support.Create(cfg.Processing, false)
	if err != nil {
		return nil, fmt.Errorf("create processors: %w", err)
	}
	c := &client{p: p, processors: proc, listener: cfg.EventListener, done: make(chan struct{})}
	c.cond = sync.NewCond(&c.mu)
	p.mu.Lock()
	p.clients = append(p.clients, c)
	c.closed = p.stopped
	p.mu.Unlock()
	go c.sendLoop()
	return c, nil
}

// stopAccepting closes every client, so an input blocked in Publish on a
// full queue returns when its run is cancelled. Events already queued are
// still sent; drain bounds how long that may take.
func (p *pipeline) stopAccepting() {
	p.mu.Lock()
	p.stopped = true
	clients := append([]*client(nil), p.clients...)
	p.mu.Unlock()
	for _, c := range clients {
		_ = c.Close()
	}
}

// Disconnect is part of beat.Pipeline. A run uses drain instead.
func (p *pipeline) Disconnect(ctx context.Context) error {
	_, err := p.drain(ctx)
	return err
}

// drain waits until every client sent or abandoned everything it was given
// and returns whether every published event was ACKed. If ctx ends first
// the queued batches are abandoned, the in-flight ConsumeLogs is cancelled,
// and drained is false.
func (p *pipeline) drain(ctx context.Context) (drained bool, err error) {
	p.mu.Lock()
	clients := append([]*client(nil), p.clients...)
	p.mu.Unlock()

	for _, c := range clients {
		c.closeForDrain()
	}
	waitAll := make(chan struct{})
	go func() {
		for _, c := range clients {
			<-c.done
		}
		close(waitAll)
	}()
	select {
	case <-waitAll:
	case <-ctx.Done():
		p.cancelSend()
		<-waitAll
	}
	p.cancelSend()

	p.mu.Lock()
	defer p.mu.Unlock()
	drained = p.failErr == nil && p.stats.abandoned == 0 && p.stats.acked == p.stats.published
	if !drained && p.failErr == nil {
		return false, fmt.Errorf("drain timed out with %d of %d events not acknowledged", p.stats.published-p.stats.acked, p.stats.published)
	}
	return drained, p.failErr
}

// forget drops a client whose send loop ended. Inputs such as aws-s3 open a
// client per SQS message, so a long run would otherwise keep every one.
func (p *pipeline) forget(c *client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, have := range p.clients {
		if have == c {
			p.clients = append(p.clients[:i], p.clients[i+1:]...)
			return
		}
	}
}

func (p *pipeline) poke() {
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

// waitAcked is the checkpoint barrier of a parked session: it waits until
// every event published so far was ACKed, and so its cursor written,
// without closing the clients, because the input keeps them for its next
// run. It returns false when a batch failed, events were abandoned or ctx
// ended first. The caller must know the input is between cycles, so nothing
// is being published.
func (p *pipeline) waitAcked(ctx context.Context) (bool, error) {
	for {
		p.mu.Lock()
		st, failErr := p.stats, p.failErr
		p.mu.Unlock()
		switch {
		case failErr != nil:
			return false, failErr
		case st.abandoned > 0:
			return false, fmt.Errorf("%d events were abandoned", st.abandoned)
		case st.acked == st.published:
			return true, nil
		}
		select {
		case <-p.changed:
		case <-ctx.Done():
			return false, fmt.Errorf("drain timed out with %d of %d events not acknowledged", st.published-st.acked, st.published)
		}
	}
}

func (p *pipeline) snapshot() pipelineStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

func (p *pipeline) fail(err error) {
	p.failed.Do(func() {
		p.mu.Lock()
		p.failErr = err
		p.mu.Unlock()
		p.poke()
		if p.onFailure != nil {
			p.onFailure(err)
		}
	})
}

// client is one pipeline client. Events are sent in the order they were
// published, which is what input-cursor's ACK handling relies on.
type client struct {
	p          *pipeline
	processors beat.Processor
	listener   beat.EventListener

	mu      sync.Mutex
	cond    *sync.Cond
	queue   []beat.Event
	closed  bool // no more events accepted
	aborted bool // sending stopped after a failure
	done    chan struct{}
}

func (c *client) Publish(e beat.Event) {
	if c.processors != nil {
		out, err := c.processors.Run(&e)
		if err != nil {
			c.p.info.Logger.Errorw("processor failed", "error", err)
		}
		if out == nil {
			c.mu.Lock()
			if !c.closed {
				c.p.mu.Lock()
				c.p.stats.dropped++
				c.p.mu.Unlock()
				if c.listener != nil {
					c.listener.AddEvent(e, false)
				}
			}
			c.mu.Unlock()
			return
		}
		e = *out
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.queue) >= c.p.maxQueue && !c.closed && !c.aborted {
		c.cond.Wait() // backpressure: the input blocks until a batch is ACKed
	}
	if c.closed || c.aborted {
		return
	}
	if c.listener != nil {
		c.listener.AddEvent(e, true)
	}
	c.queue = append(c.queue, e)
	c.p.mu.Lock()
	c.p.stats.published++
	c.p.mu.Unlock()
	c.cond.Broadcast()
}

func (c *client) PublishAll(events []beat.Event) {
	for _, e := range events {
		c.Publish(e)
	}
}

// Close stops accepting events. Like a publisher pipeline client, events
// already published keep being sent and ACKed after Close.
func (c *client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.cond.Broadcast()
	c.mu.Unlock()
	return nil
}

func (c *client) closeForDrain() { _ = c.Close() }

func (c *client) sendLoop() {
	defer close(c.done)
	defer c.p.forget(c)
	defer func() {
		if c.listener != nil {
			c.listener.ClientClosed()
		}
	}()
	for {
		c.mu.Lock()
		for len(c.queue) == 0 && !c.closed && !c.aborted {
			c.cond.Wait()
		}
		if c.aborted || (len(c.queue) == 0 && c.closed) {
			c.abandonLocked()
			c.mu.Unlock()
			return
		}
		n := min(len(c.queue), c.p.maxBatch)
		batch := c.queue[:n:n]
		c.mu.Unlock()

		err := c.send(batch)

		c.mu.Lock()
		if err != nil {
			c.aborted = true
			c.abandonLocked()
			c.cond.Broadcast()
			c.mu.Unlock()
			c.p.fail(err)
			return
		}
		c.queue = c.queue[n:]
		c.cond.Broadcast()
		c.mu.Unlock()

		if c.listener != nil {
			// Runs input-cursor's ACK handler, which writes the cursor of
			// the last event of the batch before returning. Counting the
			// ACK only afterwards means "all ACKed" implies "cursor
			// written".
			c.listener.ACKEvents(n)
		}
		c.p.mu.Lock()
		c.p.stats.acked += int64(n)
		c.p.mu.Unlock()
		c.p.poke()
	}
}

func (c *client) abandonLocked() {
	if len(c.queue) == 0 {
		return
	}
	c.p.mu.Lock()
	c.p.stats.abandoned += int64(len(c.queue))
	c.p.mu.Unlock()
	c.p.poke()
	c.queue = nil
}

func (c *client) send(batch []beat.Event) error {
	ctx := c.p.sendCtx
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("send abandoned: %w", err)
	}
	if c.p.decorate != nil {
		ctx = c.p.decorate(ctx)
	}
	logs := otelconsumer.EventsToLogs(batch, c.p.info)
	if err := c.p.consumer.ConsumeLogs(ctx, logs); err != nil {
		if errors.Is(err, context.Canceled) {
			return fmt.Errorf("send abandoned: %w", err)
		}
		return fmt.Errorf("deliver batch of %d events: %w", len(batch), err)
	}
	return nil
}
