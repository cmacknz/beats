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
	"sync"
	"time"
)

// RunOutcome says why a bounded run ended.
type RunOutcome int

const (
	// OutcomeUnset means the input did not finish the run. An input that
	// ignores BoundedRun only returns when it is cancelled, and reports
	// nothing.
	OutcomeUnset RunOutcome = iota
	// OutcomeExhausted means the input has nothing more to collect now. The
	// next run is due after the input's own interval.
	OutcomeExhausted
	// OutcomeMore means the input stopped at a safe point with work left:
	// its budget was spent, or an input limit such as CEL's max_executions
	// was reached. The next run may start at once, or after NextRunAfter.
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

// RunResult is what an input reports at the end of a bounded run.
type RunResult struct {
	Outcome RunOutcome
	// Reason is a short explanation, e.g. "budget spent" or
	// "max_executions reached".
	Reason string
	// NextRunAfter is an optional hint for the scheduler, for example a rate
	// limit reset the input knows about. Zero means no hint.
	NextRunAfter time.Duration
}

// BoundedRun asks an input for one bounded unit of work instead of running
// on its own schedule. It is set on Context by a runtime that schedules the
// input itself, such as the managed integrations job runtime. It is nil
// under standalone Filebeat and Beats receivers, and then inputs behave
// exactly as before: they run on their configured interval until
// cancelled.
//
// An input that supports bounded runs does one pass of its normal work, checks
// Spent at each safe point (a point where everything it published carries a
// cursor that is valid to resume from), calls Finish and returns. It never
// waits for its next interval.
type BoundedRun struct {
	deadline time.Time
	now      func() time.Time

	mu       sync.Mutex
	result   RunResult
	finished bool
}

// NewBoundedRun returns a BoundedRun whose budget ends at deadline. A zero
// deadline means no budget: the run ends when the input has nothing more
// to collect.
func NewBoundedRun(deadline time.Time) *BoundedRun {
	return &BoundedRun{deadline: deadline, now: time.Now}
}

// Deadline is the end of the cooperative budget. Zero means none.
func (b *BoundedRun) Deadline() time.Time { return b.deadline }

// Spent reports whether the budget is spent. Inputs check it at safe points.
func (b *BoundedRun) Spent() bool {
	return !b.deadline.IsZero() && !b.now().Before(b.deadline)
}

// Remaining is the budget left, or a negative duration when there is no
// budget.
func (b *BoundedRun) Remaining() time.Duration {
	if b.deadline.IsZero() {
		return -1
	}
	return b.deadline.Sub(b.now())
}

// Finish records how the run ended. Inputs with several sources may call it
// once per source: OutcomeMore wins over OutcomeExhausted, and the shortest
// non-zero NextRunAfter is kept.
func (b *BoundedRun) Finish(r RunResult) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.finished {
		b.result = r
		b.finished = true
		return
	}
	if r.Outcome > b.result.Outcome {
		b.result.Outcome = r.Outcome
		b.result.Reason = r.Reason
	}
	if r.NextRunAfter > 0 && (b.result.NextRunAfter == 0 || r.NextRunAfter < b.result.NextRunAfter) {
		b.result.NextRunAfter = r.NextRunAfter
	}
}

// Result returns what the input reported and whether it reported anything.
func (b *BoundedRun) Result() (RunResult, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.result, b.finished
}
