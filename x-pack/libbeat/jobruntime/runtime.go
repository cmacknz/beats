// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

// Package jobruntime runs Beats inputs as bounded jobs inside a host process
// that schedules them itself, such as the managed integrations worker. A job
// is one bounded run of one input: it starts when the host says so, stops
// when the input has nothing more to collect or its budget is spent, and
// ends with a Report the host can trust: why it stopped, and whether
// everything it published was accepted and its cursor persisted.
//
// This package is the part every Beat shares and depends only on libbeat:
// the transport to an OpenTelemetry consumer, the per-run cursor store, the
// checkpoint barrier and the report. Each input model plugs in through a
// small adapter, an Input, that creates and runs one input against the Env
// it is given. Filebeat's adapter is x-pack/filebeat/jobruntime.
//
// It needs nothing from a Beat process: no publisher pipeline, no global
// state store, no beat.Beat, no config file.
package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/consumer"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/management/status"
	"github.com/elastic/beats/v7/libbeat/publisher/processing"
	"github.com/elastic/beats/v7/libbeat/statestore"
	conf "github.com/elastic/beats/v7/pkg/config"
	"github.com/elastic/beats/v7/pkg/logp"
)

// Settings are fixed for the life of a Runtime.
type Settings struct {
	// Info identifies the host as a Beat (name, version, IDs) and carries
	// the base logger. Its Paths are used by inputs that write trace files.
	Info beat.Info
	// Consumer receives every batch. It must return only once the batch is
	// persisted; a nil error is the ACK.
	Consumer consumer.Logs
	// MaxParked is how many parked sessions the runtime keeps (see
	// RunParked). When a new one would exceed it, the session unused for
	// longest is closed. Zero means 1024.
	MaxParked int
	// ParkIdle closes a parked session that had no run for this long. Zero
	// means never.
	ParkIdle time.Duration
}

// Runtime runs jobs. It is safe for concurrent use; every Run is
// independent of every other.
type Runtime struct {
	s       Settings
	support processing.Supporter

	mu     sync.Mutex
	parked map[string]*session
}

func New(s Settings) (*Runtime, error) {
	if s.Consumer == nil {
		return nil, errors.New("jobruntime: a consumer is required")
	}
	if s.Info.Logger == nil {
		return nil, errors.New("jobruntime: Info.Logger is required")
	}
	// The same builtin processing as a Beat pipeline: event normalization,
	// ecs.version, host.name, agent.*. No global processors.
	support, err := processing.MakeDefaultBeatSupport(true)(s.Info, s.Info.Logger, conf.NewConfig())
	if err != nil {
		return nil, fmt.Errorf("jobruntime: processing: %w", err)
	}
	if s.MaxParked <= 0 {
		s.MaxParked = 1024
	}
	return &Runtime{s: s, support: support, parked: map[string]*session{}}, nil
}

// Close closes every parked session and the runtime. No run may be in
// progress.
func (r *Runtime) Close() error {
	r.mu.Lock()
	all := make([]*session, 0, len(r.parked))
	for _, s := range r.parked {
		all = append(all, s)
	}
	r.parked = map[string]*session{}
	r.mu.Unlock()
	for _, s := range all {
		s.close(time.Second)
	}
	return r.support.Close()
}

// Job is one bounded run.
type Job struct {
	// ID identifies the input across runs. It names the input (its "id"
	// setting) and so its cursor key and state index.
	ID string
	// AssignmentID identifies this run.
	AssignmentID string
	// Revision identifies the job's config. A parked session is reused
	// only by a run of the same revision.
	Revision string
	// Config is the input config as Fleet or a package compiles it,
	// including type, processors, index, pipeline, fields and tags. The
	// adapter interprets it.
	Config *conf.C
	// Store is where the cursor lives. A zero URL means the input keeps no
	// cursor: Env.States is nil.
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

// Outcome says how the input ended the run.
type Outcome int

const (
	// OutcomeUnset: the input did not finish (cancelled, hard-stopped or
	// failed).
	OutcomeUnset Outcome = iota
	// OutcomeExhausted: nothing more to collect now.
	OutcomeExhausted
	// OutcomeMore: stopped at a safe point with work left.
	OutcomeMore
)

func (o Outcome) String() string {
	switch o {
	case OutcomeExhausted:
		return "exhausted"
	case OutcomeMore:
		return "more"
	default:
		return "unset"
	}
}

// Result is what an adapter reports for its input.
type Result struct {
	Outcome      Outcome
	Reason       string
	NextRunAfter time.Duration
	// Err is an error the input recovered from by ending the run early,
	// such as a failed receive. The run fails and is retried.
	Err error
}

// Env is what the runtime gives an adapter for one run.
type Env struct {
	// Logger carries the job's fields.
	Logger *logp.Logger
	// Info is Settings.Info with Logger.
	Info beat.Info
	// Pipeline is the run's transport. Events published through it are
	// processed as in a Beat and handed to the consumer in order.
	Pipeline beat.PipelineConnector
	// States is the run's cursor store, or nil when the job has none.
	States statestore.States
	// Deadline is the end of the cooperative budget; zero means none.
	Deadline time.Time
	// Status receives the input's health. Adapters hand it to the input as
	// its status reporter; the runtime puts the last status in the Report.
	Status status.StatusReporter

	onClose *[]func()
}

// OnClose registers fn to run after the checkpoint barrier, when every event
// was ACKed and its cursor written. Adapters release what the ACK handlers
// still use there, such as an input manager that owns the cursor store.
func (e Env) OnClose(fn func()) { *e.onClose = append(*e.onClose, fn) }

// Input runs one bounded run of the job's input: it creates the input from
// job.Config, runs it with ctx (cancelled on Stop, delivery failure or the
// hard deadline) and returns once the input returned. finished is false when
// the input did not finish a run, e.g. because it was cancelled.
type Input func(ctx context.Context, job Job, env Env) (res Result, finished bool, err error)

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
// fill for any cursor input. Origin is where the input instance started
// reading, as in #55253: for a parked input that is when it was created, not
// the start of this run (see Report.Continued).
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
	Outcome      Outcome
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
	// Parked: the input was kept alive for the job's next run (RunParked).
	Parked bool
	// Continued: the run continued an input an earlier run left parked,
	// its in-memory state included. False means the input was created for
	// this run and started from the stored cursor.
	Continued bool
	// Health is the last status the input reported. Whether a run is
	// Complete says its events were accepted and its cursor saved; it does
	// not say the input is healthy. An input that could not reach its
	// source usually finishes its cycle and reports Degraded here.
	Health       Health
	CursorWrites int64
	Progress     Progress
	Duration     time.Duration
	Err          error
}

// Health is an input's status, as it reports it to Elastic Agent.
type Health struct {
	Status  status.Status
	Message string
}

// Healthy is false when the input reported itself degraded or failed.
func (h Health) Healthy() bool {
	return h.Status != status.Degraded && h.Status != status.Failed
}

// healthRecorder is the status.StatusReporter of an input: it keeps the
// last status reported. Stopping and Stopped are skipped: an input created
// for one run reports them at the end of every run, and they say nothing
// about its health.
type healthRecorder struct {
	mu   sync.Mutex
	last Health
}

func (h *healthRecorder) UpdateStatus(s status.Status, msg string) {
	if s == status.Stopping || s == status.Stopped {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = Health{Status: s, Message: msg}
}

func (h *healthRecorder) get() Health {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.last
}

// Complete is the success condition: the input finished, every event is
// accepted and the cursor covering them is persisted.
func (r Report) Complete() bool {
	return r.Err == nil && !r.Cancelled && r.Outcome != OutcomeUnset && r.Drained && r.Persisted
}

// Run runs one bounded run of the job through the adapter and blocks until
// it ended, its events were drained and its store closed. Cancelling ctx
// stops the run: the input is cancelled, then the events it already
// published are drained within DrainTimeout, so their cursor still moves.
func (r *Runtime) Run(ctx context.Context, job Job, input Input) Report {
	start := time.Now()
	rep := r.run(ctx, job, input)
	rep.Duration = time.Since(start)
	return rep
}

func (r *Runtime) run(ctx context.Context, job Job, input Input) (rep Report) {
	hardStop := job.HardStop
	if hardStop <= 0 {
		hardStop = 30 * time.Second
	}
	drainTimeout := job.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = 30 * time.Second
	}
	log := r.s.Info.Logger.With("job.id", job.ID, "job.assignment_id", job.AssignmentID)

	var onClose []func()
	defer func() {
		for i := len(onClose) - 1; i >= 0; i-- {
			onClose[i]()
		}
	}()

	// The store lives for this run only.
	var (
		states statestore.States
		store  *jobStore
	)
	if job.Store.URL != "" {
		storeCtx, cancelStore := context.WithCancel(context.Background())
		var err error
		store, err = openJobStore(storeCtx, log, job.Store, stateIndexName(job.ID), job.AssignmentID)
		if err != nil {
			cancelStore()
			rep.Err = err
			return rep
		}
		// First in onClose, so it runs last: the store outlives the input
		// manager the adapter registers, which still uses it on close.
		onClose = append(onClose, func() {
			_ = store.Close()
			cancelStore()
		})
		states = store.States()
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	info := r.s.Info
	info.Logger = log
	p := newPipeline(info, r.support, r.s.Consumer, job.Decorate, func(err error) {
		log.Errorw("delivery failed, stopping the run", "error", err)
		cancelRun()
	})

	defer context.AfterFunc(runCtx, p.stopAccepting)()

	var deadline time.Time
	if job.Budget > 0 {
		deadline = time.Now().Add(job.Budget)
		hard := time.AfterFunc(job.Budget+hardStop, func() {
			log.Warnw("budget overrun, cancelling the run", "budget", job.Budget, "hard_stop", hardStop)
			cancelRun()
		})
		defer hard.Stop()
	}

	health := &healthRecorder{}
	res, finished, runErr := input(runCtx, job, Env{
		Logger:   log,
		Info:     info,
		Pipeline: p,
		States:   states,
		Deadline: deadline,
		Status:   health,
		onClose:  &onClose,
	})
	cancelled := runCtx.Err() != nil

	// The input returned and closed its clients. Wait until everything it
	// published was ACKed and, through the input's ACK handler, the cursor
	// written. This is the checkpoint barrier.
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
	drained, drainErr := p.drain(drainCtx)
	cancelDrain()
	cancelRun() // ends goroutines the input tied to its context

	stats := p.snapshot()
	var obs storeObservation
	if store != nil {
		obs = store.observation()
	}

	rep.Outcome = res.Outcome
	rep.Reason = res.Reason
	rep.NextRunAfter = res.NextRunAfter
	rep.Cancelled = cancelled && !finished
	rep.Published = stats.published
	rep.Dropped = stats.dropped
	rep.Acked = stats.acked
	rep.Drained = drained
	rep.Persisted = obs.writeErr == nil
	rep.CursorWrites = obs.writes
	rep.Progress = progressOf(res, finished, obs)
	rep.Health = health.get()

	switch {
	case drainErr != nil:
		rep.Err = drainErr
	case obs.writeErr != nil:
		rep.Err = fmt.Errorf("cursor not persisted: %w", obs.writeErr)
	case runErr != nil:
		rep.Err = runErr
	case res.Err != nil:
		rep.Err = res.Err
	case !finished && !cancelled:
		rep.Err = errors.New("input returned without finishing its bounded run")
	}
	return rep
}

func progressOf(res Result, finished bool, obs storeObservation) Progress {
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
		case OutcomeExhausted:
			p.Phase = PhaseLive
		case OutcomeMore:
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
