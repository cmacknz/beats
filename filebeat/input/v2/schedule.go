// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package v2

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/elastic/go-concert/timed"
)

// RunOutcome says how a cycle ended.
type RunOutcome int

const (
	// OutcomeUnset means no cycle finished: the input was cancelled or
	// failed.
	OutcomeUnset RunOutcome = iota
	// OutcomeExhausted means the input has nothing more to collect now. The
	// next cycle is due after the input's interval.
	OutcomeExhausted
	// OutcomeMore means the input stopped at a safe point with work left:
	// its budget was spent, or an input limit such as CEL's max_executions
	// was reached. The next cycle may start at once, or after NextRunAfter.
	OutcomeMore
)

func (o RunOutcome) String() string {
	switch o {
	case OutcomeExhausted:
		return "exhausted"
	case OutcomeMore:
		return "more"
	default:
		return "unset"
	}
}

// RunResult is what an input reports at the end of a cycle.
type RunResult struct {
	Outcome RunOutcome
	// Reason is a short explanation, e.g. "budget spent" or
	// "max_executions reached".
	Reason string
	// NextRunAfter is an optional hint for the scheduler, for example a rate
	// limit reset the input knows about. Zero means no hint.
	NextRunAfter time.Duration
	// Err ends a cycle early on an error the input recovers from by itself,
	// such as a failed receive or listing it has already reported through
	// its status. Unlike an error returned from the cycle, it does not stop
	// the input: the default scheduler carries on with the next cycle, and
	// a runtime reports the run as failed and schedules a retry.
	Err error
}

// Budget bounds one cycle. An input checks it at its safe points: points
// where everything it published carries a cursor that is valid to resume
// from. Under the default scheduler the budget is never spent, so the same
// checks cost nothing and change nothing.
type Budget interface {
	// Spent reports whether the cycle should stop at its next safe point.
	Spent() bool
	// Remaining is the budget left. It is effectively infinite when there
	// is no budget, and negative once it is spent.
	Remaining() time.Duration
}

// Cycle is one pass of an input's collection: it collects until it has
// nothing more to collect or its budget is spent, and says which.
type Cycle func(ctx context.Context, budget Budget) (RunResult, error)

// Pace is how often an input wants its cycles to run.
type Pace struct {
	// Interval between cycles.
	Interval time.Duration
	// AfterEnd measures Interval from the end of the previous cycle
	// (timed.Wait) instead of from its start (timed.Periodic).
	AfterEnd bool
}

// Scheduler runs an input's cycles. The input owns its setup and its state
// between cycles; the scheduler owns when cycles run. Inputs never ask
// which scheduler they run under.
type Scheduler interface {
	// Run runs cycle until the schedule ends, ctx is cancelled or cycle
	// returns an error. pace is the input's configured pace.
	Run(ctx context.Context, pace Pace, cycle Cycle) error
}

// Periodic is the default Scheduler, used by standalone Filebeat and Beats
// receivers: it runs a cycle now and then at the input's pace until ctx is
// cancelled, with no budget. It ignores the cycle's result, as inputs did
// before cycles reported one.
var Periodic Scheduler = periodic{}

type periodic struct{}

func (periodic) Run(ctx context.Context, pace Pace, cycle Cycle) error {
	if _, err := cycle(ctx, Unlimited); err != nil {
		return err
	}
	if pace.AfterEnd {
		for timed.Wait(ctx, pace.Interval) == nil {
			if _, err := cycle(ctx, Unlimited); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	return timed.Periodic(ctx, pace.Interval, func() error {
		_, err := cycle(ctx, Unlimited)
		return err
	})
}

// Unlimited is a Budget that is never spent.
var Unlimited Budget = unlimited{}

type unlimited struct{}

func (unlimited) Spent() bool              { return false }
func (unlimited) Remaining() time.Duration { return math.MaxInt64 }

// Once is the Scheduler of a runtime that schedules inputs itself: Run runs
// one cycle against a budget ending at the deadline and records its result.
// It does not wait for the interval; the runtime decides when the next cycle
// runs, from the result.
//
// An input with several sources (input-cursor) shares one Once between them;
// each source's cycle is recorded and merged.
type Once struct {
	deadline time.Time
	now      func() time.Time

	mu     sync.Mutex
	result RunResult
	ran    bool
}

// NewOnce returns a Once whose budget ends at deadline. A zero deadline means
// no budget: the cycle ends when the input has nothing more to collect.
func NewOnce(deadline time.Time) *Once {
	return &Once{deadline: deadline, now: time.Now}
}

func (o *Once) Run(ctx context.Context, _ Pace, cycle Cycle) error {
	res, err := cycle(ctx, o)
	if err != nil {
		return err
	}
	o.record(res)
	return nil
}

func (o *Once) Spent() bool {
	return !o.deadline.IsZero() && !o.now().Before(o.deadline)
}

func (o *Once) Remaining() time.Duration {
	if o.deadline.IsZero() {
		return math.MaxInt64
	}
	return o.deadline.Sub(o.now())
}

// record merges a cycle's result: OutcomeMore wins over OutcomeExhausted,
// the shortest non-zero NextRunAfter is kept, and so is the first Err.
func (o *Once) record(r RunResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.ran {
		o.result, o.ran = r, true
		return
	}
	if r.Outcome > o.result.Outcome {
		o.result.Outcome = r.Outcome
		o.result.Reason = r.Reason
	}
	if r.NextRunAfter > 0 && (o.result.NextRunAfter == 0 || r.NextRunAfter < o.result.NextRunAfter) {
		o.result.NextRunAfter = r.NextRunAfter
	}
	if o.result.Err == nil {
		o.result.Err = r.Err
	}
}

// Result returns the merged result and whether any cycle finished.
func (o *Once) Result() (RunResult, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.result, o.ran
}
