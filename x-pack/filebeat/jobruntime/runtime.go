// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

// Package jobruntime runs Filebeat inputs as bounded jobs inside a host
// process that schedules them itself, such as the managed integrations
// worker. A job is one bounded run of one input: it starts when the host
// says so, stops when the input has nothing more to collect or its budget is
// spent, and ends with a Report the host can trust: why it stopped, and
// whether everything it published was accepted and its cursor persisted.
//
// The runtime uses the inputs unchanged (the same v2.Plugin and the same
// input-cursor machinery Filebeat uses) and needs nothing from a Beat
// process: no publisher pipeline, no global state store, no beat.Beat, no
// config file. Inputs that support bounded runs see v2.Context.Bounded;
// standalone Filebeat and Beats receivers never set it and are unaffected.
package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/consumer"

	"github.com/elastic/beats/v7/filebeat/channel"
	v2 "github.com/elastic/beats/v7/filebeat/input/v2"
	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/publisher/processing"
	"github.com/elastic/beats/v7/libbeat/statestore"
	conf "github.com/elastic/beats/v7/pkg/config"
	"github.com/elastic/beats/v7/pkg/logp"
	"github.com/elastic/beats/v7/pkg/monitoring"
)

// PluginFactory builds an input plugin over the run's cursor store, e.g.
// cel.Plugin.
type PluginFactory func(log *logp.Logger, store statestore.States) v2.Plugin

// Settings are fixed for the life of a Runtime.
type Settings struct {
	// Info identifies the host as a Beat (name, version, IDs) and carries
	// the base logger. Its Paths are used by inputs that write trace files.
	Info beat.Info
	// Consumer receives every batch. It must return only once the batch is
	// persisted; a nil error is the ACK.
	Consumer consumer.Logs
	// Plugins are the input types this runtime runs. Only inputs that
	// implement bounded runs belong here: an input that ignores
	// v2.Context.Bounded would run until its hard deadline.
	Plugins map[string]PluginFactory
}

// Runtime runs jobs. It is safe for concurrent use; every Run is
// independent of every other.
type Runtime struct {
	s       Settings
	support processing.Supporter
}

func New(s Settings) (*Runtime, error) {
	if s.Consumer == nil {
		return nil, errors.New("jobruntime: a consumer is required")
	}
	if s.Info.Logger == nil {
		return nil, errors.New("jobruntime: Info.Logger is required")
	}
	// The same builtin processing as a Filebeat pipeline: event
	// normalization, ecs.version, host.name, agent.*. No global processors.
	support, err := processing.MakeDefaultBeatSupport(true)(s.Info, s.Info.Logger, conf.NewConfig())
	if err != nil {
		return nil, fmt.Errorf("jobruntime: processing: %w", err)
	}
	return &Runtime{s: s, support: support}, nil
}

func (r *Runtime) Close() error { return r.support.Close() }

// Job is one bounded run.
type Job struct {
	// ID identifies the input across runs. It names the input (its "id"
	// setting) and so its cursor key and state index.
	ID string
	// AssignmentID identifies this run.
	AssignmentID string
	// Config is the input config as Fleet or a package compiles it,
	// including type, processors, index, pipeline, fields and tags.
	Config *conf.C
	// Store is where the cursor lives.
	Store StoreSettings
	// Budget is the cooperative budget: at its end the input stops at its
	// next safe point. Zero means none.
	Budget time.Duration
	// HardStop is how long after the budget the run is cancelled if the
	// input has not reached a safe point. Zero means 30s.
	HardStop time.Duration
	// DrainTimeout bounds the wait for published events to be ACKed after
	// the input returned. Zero means 30s.
	DrainTimeout time.Duration
	// Decorate is applied to the context of every ConsumeLogs call, e.g. to
	// add the job's destination as client metadata.
	Decorate func(context.Context) context.Context
}

// Phase is the progress phase, as in elastic/beats#55253.
type Phase string

const (
	PhaseUnknown  Phase = "unknown"
	PhaseBackfill Phase = "backfill"
	PhaseLive     Phase = "live"
)

// Origin is where the run started reading, as in elastic/beats#55253.
type Origin string

const (
	OriginUnknown    Origin = "unknown"
	OriginCheckpoint Origin = "checkpoint" // resumed from a stored cursor
	OriginInitial    Origin = "initial"    // no cursor, started from the config
)

// Progress is the subset of the elastic/beats#55253 model a bounded run can
// fill for any cursor input.
type Progress struct {
	Phase          Phase
	Origin         Origin
	OriginTime     time.Time // when the cursor resumed from was written
	LastCheckpoint time.Time // last successful cursor write; OriginTime if none in this run
}

// Report is the trusted result of a run.
type Report struct {
	// Outcome is how the input ended the run: exhausted (nothing more now)
	// or more (stopped at a safe point with work left). Unset when it did
	// not finish: cancelled, hard-stopped or failed.
	Outcome      v2.RunOutcome
	Reason       string
	NextRunAfter time.Duration
	// Cancelled is true when the run was stopped from outside (Stop or the
	// hard deadline) before the input finished.
	Cancelled bool

	Published int64 // events sent to the consumer
	Dropped   int64 // events dropped by processors
	Acked     int64
	// Drained: every published event was ACKed before the drain deadline.
	Drained bool
	// Persisted: every cursor write of the run succeeded.
	Persisted bool
	// Fenced: a cursor write was refused because a newer assignment owns
	// the job.
	Fenced       bool
	CursorWrites int64
	Progress     Progress
	Duration     time.Duration
	Err          error
}

// Complete is the success condition: the input finished, every event is
// accepted and the cursor covering them is persisted.
func (r Report) Complete() bool {
	return r.Err == nil && !r.Cancelled && r.Outcome != v2.OutcomeUnset && r.Drained && r.Persisted
}

// Run runs one bounded run of the job and blocks until it ended, its events
// were drained and its store closed. Cancelling ctx stops the run: the
// input is cancelled, then the events it already published are drained
// within DrainTimeout, so their cursor still moves.
func (r *Runtime) Run(ctx context.Context, job Job) Report {
	start := time.Now()
	rep := r.run(ctx, job)
	rep.Duration = time.Since(start)
	return rep
}

func (r *Runtime) run(ctx context.Context, job Job) (rep Report) {
	hardStop := job.HardStop
	if hardStop <= 0 {
		hardStop = 30 * time.Second
	}
	drainTimeout := job.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = 30 * time.Second
	}

	inputType, err := job.Config.String("type", -1)
	if err != nil {
		rep.Err = fmt.Errorf("input config has no type: %w", err)
		return rep
	}
	factory, ok := r.s.Plugins[inputType]
	if !ok {
		rep.Err = fmt.Errorf("input type %q does not support bounded runs", inputType)
		return rep
	}
	log := r.s.Info.Logger.With("job.id", job.ID, "job.assignment_id", job.AssignmentID, "input.type", inputType)

	cfg, err := conf.NewConfigFrom(job.Config)
	if err != nil {
		rep.Err = err
		return rep
	}
	// The job id is the input id: it keys the cursor.
	if err := cfg.SetString("id", -1, job.ID); err != nil {
		rep.Err = err
		return rep
	}

	// The store lives for this run only.
	storeCtx, cancelStore := context.WithCancel(context.Background())
	defer cancelStore()
	store, err := openJobStore(storeCtx, log, job.Store, stateIndexName(job.ID), job.AssignmentID)
	if err != nil {
		rep.Err = err
		return rep
	}
	defer store.Close()

	plugin := factory(log, store.States())
	inp, err := plugin.Manager.Create(cfg)
	if err != nil {
		plugin.Manager.Close()
		rep.Err = fmt.Errorf("configure input: %w", err)
		return rep
	}
	// Closing the manager releases the cursor store once the input stopped.
	defer plugin.Manager.Close()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	info := r.s.Info
	info.Logger = log
	p := newPipeline(info, r.support, r.s.Consumer, job.Decorate, func(err error) {
		log.Errorw("delivery failed, stopping the run", "error", err)
		cancelRun()
	})
	connector, err := channel.WithCommonInputSettings(info, p, cfg)
	if err != nil {
		rep.Err = fmt.Errorf("input settings: %w", err)
		return rep
	}

	var deadline time.Time
	if job.Budget > 0 {
		deadline = time.Now().Add(job.Budget)
		hard := time.AfterFunc(job.Budget+hardStop, func() {
			log.Warnw("budget overrun, cancelling the run", "budget", job.Budget, "hard_stop", hardStop)
			cancelRun()
		})
		defer hard.Stop()
	}
	bounded := v2.NewBoundedRun(deadline)
	v2ctx := v2.Context{
		Logger:          log,
		ID:              job.ID,
		IDWithoutName:   job.ID,
		Name:            inputType,
		Agent:           info,
		Cancelation:     runCtx,
		MetricsRegistry: monitoring.NewRegistry(),
		Bounded:         bounded,
	}

	runErr := inp.Run(v2ctx, connector)
	cancelled := runCtx.Err() != nil

	// The input returned and closed its client. Wait until everything it
	// published was ACKed and, through input-cursor's ACK handler, the
	// cursor written. This is the checkpoint barrier.
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
	drained, drainErr := p.drain(drainCtx)
	cancelDrain()
	cancelRun() // ends goroutines the input tied to its context

	res, finished := bounded.Result()
	stats := p.snapshot()
	obs := store.observation()

	rep.Outcome = res.Outcome
	rep.Reason = res.Reason
	rep.NextRunAfter = res.NextRunAfter
	rep.Cancelled = cancelled && !finished
	rep.Published = stats.published
	rep.Dropped = stats.dropped
	rep.Acked = stats.acked
	rep.Drained = drained
	rep.Persisted = obs.writeErr == nil
	rep.Fenced = obs.fenced
	rep.CursorWrites = obs.writes
	rep.Progress = progressOf(res, finished, obs)

	switch {
	case drainErr != nil:
		rep.Err = drainErr
	case obs.writeErr != nil:
		rep.Err = fmt.Errorf("cursor not persisted: %w", obs.writeErr)
	case runErr != nil:
		rep.Err = runErr
	case !finished && !cancelled:
		rep.Err = fmt.Errorf("input %s returned without finishing its bounded run", inputType)
	}
	return rep
}

func progressOf(res v2.RunResult, finished bool, obs storeObservation) Progress {
	p := Progress{Phase: PhaseUnknown, Origin: OriginInitial}
	if obs.found {
		p.Origin = OriginCheckpoint
		p.OriginTime = obs.foundUpdated
	}
	p.LastCheckpoint = obs.lastCheckpoint
	if p.LastCheckpoint.IsZero() {
		p.LastCheckpoint = p.OriginTime
	}
	if finished {
		switch res.Outcome {
		case v2.OutcomeExhausted:
			p.Phase = PhaseLive
		case v2.OutcomeMore:
			p.Phase = PhaseBackfill
		}
	}
	return p
}

// stateIndexName turns a job id into the agentless-state-<name> index
// suffix: lowercase, no characters Elasticsearch refuses in index names.
func stateIndexName(id string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(id) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}
