// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/elastic/beats/v7/pkg/logp"
)

// Parked is an input that stays alive between its runs. Between runs it does
// nothing: it holds no job slot, makes no requests and publishes nothing. It
// keeps what a running Beat would keep between two intervals: its in-memory
// state, its compiled program, its HTTP client and its session with the
// source.
//
// This is for inputs whose correctness depends on that state. A CEL program
// persists only state.cursor; everything else in state (page tokens,
// worklists, cached auth tokens) lives in memory, and many integrations
// cannot resume a pagination, or resume it wrongly, from the cursor alone.
// Parking makes a bounded run equivalent to an interval of a running Beat,
// and losing the session (the worker restarts, or the job moves to another
// worker) equivalent to restarting that Beat.
type Parked interface {
	// Start creates the input and runs it until ctx is cancelled. It
	// returns when the input exited.
	Start(ctx context.Context, job Job, env Env) error
	// Tick runs one cycle of the input on a budget ending at deadline
	// (zero: no budget) and returns how it ended. finished is false when
	// ctx ended before the cycle did.
	Tick(ctx context.Context, deadline time.Time) (res Result, finished bool)
}

// session is one parked input with everything that lives as long as it
// does: its transport clients and its cursor store.
type session struct {
	id       string
	revision string
	log      *logp.Logger
	store    *jobStore
	p        *pipeline
	in       Parked

	ctx     context.Context
	cancel  context.CancelFunc
	exited  chan struct{}
	exitErr error
	onClose []func()
	health  *healthRecorder

	// Guarded by Runtime.mu.
	busy     bool
	runs     int
	lastUsed time.Time
}

// RunParked is Run for an input that is parked between its runs. The first
// run of a job creates the input; it resumes from the stored cursor, like
// Run. Later runs of the same job and revision reuse it and continue from
// its in-memory state. The input stays parked only after a run that
// completed: one that was cancelled, hard-stopped, failed or not drained
// closes it, and the next run starts again from the stored cursor, as a
// restarted Beat would.
func (r *Runtime) RunParked(ctx context.Context, job Job, newInput func() Parked) Report {
	start := time.Now()
	rep := r.runParked(ctx, job, newInput)
	rep.Duration = time.Since(start)
	return rep
}

func (r *Runtime) runParked(ctx context.Context, job Job, newInput func() Parked) (rep Report) {
	hardStop := job.HardStop
	if hardStop <= 0 {
		hardStop = 30 * time.Second
	}
	drainTimeout := job.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = 30 * time.Second
	}

	s, resumed, err := r.acquire(job, newInput)
	if err != nil {
		rep.Err = err
		return rep
	}
	if s.store != nil {
		s.store.beginRun()
	}
	before := s.p.snapshot()

	// The tick ends with the caller's ctx (a stop), the hard deadline, or
	// the session (a delivery failure, or the input exiting).
	tickCtx, cancelTick := context.WithCancel(ctx)
	defer cancelTick()
	defer context.AfterFunc(s.ctx, cancelTick)()
	var (
		deadline    time.Time
		hardStopped atomic.Bool
	)
	if job.Budget > 0 {
		deadline = time.Now().Add(job.Budget)
		hard := time.AfterFunc(job.Budget+hardStop, func() {
			s.log.Warnw("budget overrun, cancelling the run", "budget", job.Budget, "hard_stop", hardStop)
			hardStopped.Store(true)
			cancelTick()
		})
		defer hard.Stop()
	}

	type ticked struct {
		res      Result
		finished bool
	}
	done := make(chan ticked, 1)
	go func() {
		res, finished := s.in.Tick(tickCtx, deadline)
		done <- ticked{res, finished}
	}()
	var t ticked
	select {
	case t = <-done:
	case <-s.exited:
		cancelTick()
		t = <-done
		t.finished = false
	}
	cancelled := !t.finished && (ctx.Err() != nil || hardStopped.Load())

	// The checkpoint barrier. A cycle that finished leaves the input idle
	// with its clients open: wait for the ACKs without closing them.
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
	defer cancelDrain()
	var (
		drained  bool
		drainErr error
	)
	park := t.finished
	if park {
		drained, drainErr = s.p.waitAcked(drainCtx)
		park = drained
	}
	var obs storeObservation
	if s.store != nil {
		obs = s.store.observation()
		park = park && obs.writeErr == nil
	}
	if !park {
		// Close the session: stop the input, then drain what it published
		// in the time left, so its cursor still moves.
		d, err := r.release(s, drainCtx)
		if !t.finished || drainErr == nil {
			drained, drainErr = d, err
		}
		if s.store != nil {
			obs = s.store.observation()
		}
	}

	stats := s.p.snapshot()
	rep.Outcome = t.res.Outcome
	rep.Reason = t.res.Reason
	rep.NextRunAfter = t.res.NextRunAfter
	rep.Cancelled = cancelled
	rep.Published = stats.published - before.published
	rep.Dropped = stats.dropped - before.dropped
	rep.Acked = stats.acked - before.acked
	rep.Drained = drained
	rep.Persisted = obs.writeErr == nil
	rep.CursorWrites = obs.writes
	rep.Parked = park
	rep.Continued = resumed
	rep.Progress = progressOf(t.res, t.finished, obs)
	rep.Health = s.health.get()

	switch {
	case drainErr != nil:
		rep.Err = drainErr
	case obs.writeErr != nil:
		rep.Err = fmt.Errorf("cursor not persisted: %w", obs.writeErr)
	case !t.finished && s.exitErr != nil && !errors.Is(s.exitErr, context.Canceled):
		rep.Err = s.exitErr
	case t.res.Err != nil:
		rep.Err = t.res.Err
	case !t.finished && !cancelled:
		rep.Err = errors.New("input did not finish its bounded run")
	}

	if park {
		r.mu.Lock()
		s.busy = false
		s.runs++
		s.lastUsed = time.Now()
		r.mu.Unlock()
	}
	return rep
}

// acquire returns the job's parked session, marked busy, creating it when
// there is none or its revision differs. resumed says an earlier run left
// it parked.
func (r *Runtime) acquire(job Job, newInput func() Parked) (s *session, resumed bool, err error) {
	var closing []*session
	r.mu.Lock()
	now := time.Now()
	for id, have := range r.parked {
		if have.busy {
			continue
		}
		stale := id == job.ID && have.revision != job.Revision
		idle := r.s.ParkIdle > 0 && id != job.ID && now.Sub(have.lastUsed) > r.s.ParkIdle
		if stale || idle {
			delete(r.parked, id)
			closing = append(closing, have)
		}
	}
	s = r.parked[job.ID]
	switch {
	case s != nil && s.busy:
		r.mu.Unlock()
		return nil, false, fmt.Errorf("job %s is already running", job.ID)
	case s != nil:
		s.busy = true
		resumed = true
	default:
		// Make room: close the session unused for longest.
		for len(r.parked) >= r.s.MaxParked {
			var oldest *session
			for _, have := range r.parked {
				if !have.busy && (oldest == nil || have.lastUsed.Before(oldest.lastUsed)) {
					oldest = have
				}
			}
			if oldest == nil {
				break
			}
			delete(r.parked, oldest.id)
			closing = append(closing, oldest)
		}
	}
	r.mu.Unlock()
	for _, c := range closing {
		c.close(time.Second)
	}
	if s != nil {
		return s, true, nil
	}

	s, err = r.open(job, newInput())
	if err != nil {
		return nil, false, err
	}
	r.mu.Lock()
	if _, raced := r.parked[job.ID]; raced {
		r.mu.Unlock()
		s.close(time.Second)
		return nil, false, fmt.Errorf("job %s is already running", job.ID)
	}
	s.busy = true
	r.parked[job.ID] = s
	r.mu.Unlock()
	return s, false, nil
}

// open creates a session and starts its input, which then waits for its
// first Tick.
func (r *Runtime) open(job Job, in Parked) (*session, error) {
	log := r.s.Info.Logger.With("job.id", job.ID)
	ctx, cancel := context.WithCancel(context.Background())
	s := &session{id: job.ID, revision: job.Revision, log: log, in: in, ctx: ctx, cancel: cancel, exited: make(chan struct{}), health: &healthRecorder{}}

	env := Env{Logger: log, Status: s.health, onClose: &s.onClose}
	if job.Store.URL != "" {
		// The store outlives the input's context: the events drained after
		// a stop still write their cursor.
		storeCtx, cancelStore := context.WithCancel(context.Background())
		store, err := openJobStore(storeCtx, log, job.Store, stateIndexName(job.ID), job.AssignmentID)
		if err != nil {
			cancelStore()
			cancel()
			return nil, err
		}
		s.store = store
		// First in onClose, so it runs last; see Runtime.run.
		s.onClose = append(s.onClose, func() {
			_ = store.Close()
			cancelStore()
		})
		env.States = store.States()
	}
	info := r.s.Info
	info.Logger = log
	env.Info = info
	s.p = newPipeline(info, r.support, r.s.Consumer, job.Decorate, func(err error) {
		log.Errorw("delivery failed, closing the session", "error", err)
		cancel()
	})
	env.Pipeline = s.p
	context.AfterFunc(ctx, s.p.stopAccepting)

	go func() {
		defer close(s.exited)
		s.exitErr = in.Start(ctx, job, env)
	}()
	return s, nil
}

// release closes a session after a run that did not leave it parked.
func (r *Runtime) release(s *session, drainCtx context.Context) (bool, error) {
	r.mu.Lock()
	if r.parked[s.id] == s {
		delete(r.parked, s.id)
	}
	r.mu.Unlock()
	return s.closeWith(drainCtx)
}

func (s *session) close(drain time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), drain)
	defer cancel()
	_, _ = s.closeWith(ctx)
}

// closeWith stops the input, drains what it published until drainCtx ends,
// and closes the store.
func (s *session) closeWith(drainCtx context.Context) (bool, error) {
	s.cancel()
	<-s.exited
	drained, err := s.p.drain(drainCtx)
	for i := len(s.onClose) - 1; i >= 0; i-- {
		s.onClose[i]()
	}
	return drained, err
}

// Evict closes the job's parked session, if it has one that is not running.
// A host calls it when it no longer holds the job.
func (r *Runtime) Evict(jobID string) bool {
	r.mu.Lock()
	s := r.parked[jobID]
	if s == nil || s.busy {
		r.mu.Unlock()
		return false
	}
	delete(r.parked, jobID)
	r.mu.Unlock()
	s.close(time.Second)
	return true
}

// Parked returns how many sessions are parked or running.
func (r *Runtime) Parked() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.parked)
}
