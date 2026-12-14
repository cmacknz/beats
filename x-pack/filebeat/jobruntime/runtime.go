// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

// Package jobruntime is Filebeat's adapter to the shared job runtime in
// x-pack/libbeat/jobruntime. It runs Filebeat v2 inputs, unchanged, as
// bounded jobs: it creates the input from its plugin, applies the same
// input settings Filebeat applies, and runs it under a scheduler of its
// own, so an input that collects through v2.Context.Schedule does one cycle
// on the job's budget instead of looping on its interval. The input never
// knows the difference.
//
// Run creates the input for one run and closes it (v2.Once). RunParked
// keeps it alive, idle, between runs (v2.Triggered), for inputs such as CEL
// that carry state in memory from one interval to the next.
package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/elastic/beats/v7/filebeat/channel"
	v2 "github.com/elastic/beats/v7/filebeat/input/v2"
	"github.com/elastic/beats/v7/libbeat/statestore"
	conf "github.com/elastic/beats/v7/pkg/config"
	"github.com/elastic/beats/v7/pkg/logp"
	"github.com/elastic/beats/v7/pkg/monitoring"
	core "github.com/elastic/beats/v7/x-pack/libbeat/jobruntime"
)

// PluginFactory builds an input plugin over the run's cursor store, e.g.
// cel.Plugin.
type PluginFactory func(log *logp.Logger, store statestore.States) v2.Plugin

// Runtime runs Filebeat inputs as jobs.
type Runtime struct {
	core    *core.Runtime
	plugins map[string]PluginFactory
	log     *logp.Logger
}

// New returns a Runtime for the given plugins. Only inputs that collect
// through v2.Context.Schedule belong here: any other input would run until
// its hard deadline.
func New(s core.Settings, plugins map[string]PluginFactory) (*Runtime, error) {
	c, err := core.New(s)
	if err != nil {
		return nil, err
	}
	return &Runtime{core: c, plugins: plugins, log: s.Info.Logger}, nil
}

func (r *Runtime) Close() error { return r.core.Close() }

// Run runs one bounded run of a Filebeat input. The input says how: one
// whose plugin is Stateful stays parked between its runs (RunParked), any
// other is created for the run and closed after it (RunOnce).
func (r *Runtime) Run(ctx context.Context, job core.Job) core.Report {
	if r.stateful(job) {
		return r.RunParked(ctx, job)
	}
	return r.RunOnce(ctx, job)
}

// stateful reports whether the job's input declares that it carries state
// in memory between cycles.
func (r *Runtime) stateful(job core.Job) bool {
	inputType, err := job.Config.String("type", -1)
	if err != nil {
		return false
	}
	factory, ok := r.plugins[inputType]
	if !ok {
		return false
	}
	return factory(r.log, nil).Stateful
}

// RunOnce creates the input for this run and closes it afterwards, whatever
// its plugin says. See core.Runtime.Run.
func (r *Runtime) RunOnce(ctx context.Context, job core.Job) core.Report {
	return r.core.Run(ctx, job, r.runInput)
}

// RunParked runs one bounded run of a Filebeat input that stays parked,
// whatever its plugin says; Run chooses it for a Stateful input. Parked,
// the input stays alive but idle between its runs, so the next run of the same job
// continues from its in-memory state. See core.Runtime.RunParked. CEL needs
// it: a CEL program persists only its cursor, and many integrations keep
// their pagination or their session in the rest of state.
func (r *Runtime) RunParked(ctx context.Context, job core.Job) core.Report {
	return r.core.RunParked(ctx, job, func() core.Parked {
		return &parkedInput{r: r, trigger: v2.NewTriggered()}
	})
}

// Evict closes the job's parked input, if any. See core.Runtime.Evict.
func (r *Runtime) Evict(jobID string) bool { return r.core.Evict(jobID) }

// Parked returns how many inputs are parked or running a parked run.
func (r *Runtime) Parked() int { return r.core.Parked() }

func (r *Runtime) runInput(ctx context.Context, job core.Job, env core.Env) (core.Result, bool, error) {
	// The only thing that makes this a bounded run: the scheduler runs one
	// cycle on the job's budget instead of looping on the input's interval.
	once := v2.NewOnce(env.Deadline)
	runErr := r.start(ctx, job, env, once)
	res, finished := once.Result()
	return result(res), finished, runErr
}

// parkedInput is a v2 input under a v2.Triggered scheduler: it runs a cycle
// when the runtime ticks it and waits in between.
type parkedInput struct {
	r       *Runtime
	trigger *v2.Triggered
}

func (p *parkedInput) Start(ctx context.Context, job core.Job, env core.Env) error {
	return p.r.start(ctx, job, env, p.trigger)
}

func (p *parkedInput) Tick(ctx context.Context, deadline time.Time) (core.Result, bool) {
	res, finished := p.trigger.Tick(ctx, deadline)
	return result(res), finished
}

// start creates the job's input and runs it under scheduler until it
// returns.
func (r *Runtime) start(ctx context.Context, job core.Job, env core.Env, scheduler v2.Scheduler) error {
	inputType, err := job.Config.String("type", -1)
	if err != nil {
		return fmt.Errorf("input config has no type: %w", err)
	}
	factory, ok := r.plugins[inputType]
	if !ok {
		return fmt.Errorf("input type %q does not support bounded runs", inputType)
	}
	if env.States == nil {
		return errors.New("filebeat inputs need a cursor store")
	}
	log := env.Logger.With("input.type", inputType)

	cfg, err := conf.NewConfigFrom(job.Config)
	if err != nil {
		return err
	}
	// The job id is the input id: it keys the cursor.
	if err := cfg.SetString("id", -1, job.ID); err != nil {
		return err
	}

	plugin := factory(log, env.States)
	// Closing the manager releases the cursor store. It runs after the
	// checkpoint barrier, because the ACK handlers write through it.
	env.OnClose(func() { plugin.Manager.Close() })
	inp, err := plugin.Manager.Create(cfg)
	if err != nil {
		return fmt.Errorf("configure input: %w", err)
	}

	info := env.Info
	info.Logger = log
	connector, err := channel.WithCommonInputSettings(info, env.Pipeline, cfg)
	if err != nil {
		return fmt.Errorf("input settings: %w", err)
	}

	inputCtx := v2.Context{
		Logger:          log,
		ID:              job.ID,
		IDWithoutName:   job.ID,
		Name:            inputType,
		Agent:           info,
		Cancelation:     ctx,
		MetricsRegistry: monitoring.NewRegistry(),
		Scheduler:       scheduler,
	}
	return inp.Run(inputCtx.WithStatusReporter(env.Status), connector)
}

func result(res v2.RunResult) core.Result {
	return core.Result{
		Outcome:      outcome(res.Outcome),
		Reason:       res.Reason,
		NextRunAfter: res.NextRunAfter,
		Err:          res.Err,
	}
}

func outcome(o v2.RunOutcome) core.Outcome {
	switch o {
	case v2.OutcomeExhausted:
		return core.OutcomeExhausted
	case v2.OutcomeMore:
		return core.OutcomeMore
	default:
		return core.OutcomeUnset
	}
}
