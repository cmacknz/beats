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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultScheduleLoopsWithoutBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cycles int
	err := Context{}.Schedule(ctx, time.Millisecond, func(_ context.Context, b Budget) (RunResult, error) {
		assert.False(t, b.Spent())
		assert.Greater(t, b.Remaining(), 24*time.Hour)
		cycles++
		if cycles == 3 {
			cancel()
		}
		return RunResult{Outcome: OutcomeMore}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 3, cycles)
}

func TestOnceRunsOneCycleOnBudget(t *testing.T) {
	once := NewOnce(time.Now().Add(-time.Second))
	var cycles int
	err := Context{Scheduler: once}.Schedule(context.Background(), time.Hour, func(_ context.Context, b Budget) (RunResult, error) {
		cycles++
		assert.True(t, b.Spent())
		return RunResult{Outcome: OutcomeMore, Reason: "budget spent"}, nil
	})
	require.NoError(t, err)
	assert.Equal(t, 1, cycles)
	res, ok := once.Result()
	assert.True(t, ok)
	assert.Equal(t, OutcomeMore, res.Outcome)
}

var errReceive = errors.New("receive failed")

func TestDefaultScheduleAfterEndKeepsGoingOnCycleErr(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cycles int
	err := Context{}.SchedulePaced(ctx, Pace{Interval: time.Millisecond, AfterEnd: true}, func(context.Context, Budget) (RunResult, error) {
		cycles++
		if cycles == 3 {
			cancel()
		}
		return RunResult{Outcome: OutcomeExhausted, Err: errReceive}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 3, cycles)
}

func TestOnceMergesSources(t *testing.T) {
	once := NewOnce(time.Time{})
	run := func(r RunResult) {
		require.NoError(t, once.Run(context.Background(), Pace{}, func(context.Context, Budget) (RunResult, error) { return r, nil }))
	}
	run(RunResult{Outcome: OutcomeExhausted})
	run(RunResult{Outcome: OutcomeMore, Reason: "rate limited", NextRunAfter: time.Minute})
	run(RunResult{Outcome: OutcomeExhausted, NextRunAfter: time.Second, Err: errReceive})
	run(RunResult{Outcome: OutcomeExhausted, Err: errors.New("later")})
	res, _ := once.Result()
	assert.Equal(t, RunResult{Outcome: OutcomeMore, Reason: "rate limited", NextRunAfter: time.Second, Err: errReceive}, res)

	failed := NewOnce(time.Time{})
	err := failed.Run(context.Background(), Pace{}, func(context.Context, Budget) (RunResult, error) { return RunResult{}, errors.New("boom") })
	require.Error(t, err)
	_, ok := failed.Result()
	assert.False(t, ok)
}

func TestTriggeredRunsOneCyclePerTick(t *testing.T) {
	trig := NewTriggered()
	ctx, cancel := context.WithCancel(context.Background())
	var cycles int
	exited := make(chan error, 1)
	go func() {
		// State kept between cycles, as an input would.
		exited <- trig.Run(ctx, Pace{Interval: time.Hour}, func(_ context.Context, b Budget) (RunResult, error) {
			cycles++
			if b.Spent() {
				return RunResult{Outcome: OutcomeMore, Reason: "budget spent"}, nil
			}
			return RunResult{Outcome: OutcomeExhausted}, nil
		})
	}()

	res, finished := trig.Tick(context.Background(), time.Time{})
	require.True(t, finished)
	assert.Equal(t, OutcomeExhausted, res.Outcome)

	res, finished = trig.Tick(context.Background(), time.Now().Add(-time.Second))
	require.True(t, finished)
	assert.Equal(t, OutcomeMore, res.Outcome)

	// No tick, no cycle: the input waits.
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 2, cycles)

	cancel()
	require.ErrorIs(t, <-exited, context.Canceled)

	// A tick nobody answers ends with its context.
	tctx, tcancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer tcancel()
	_, finished = trig.Tick(tctx, time.Time{})
	assert.False(t, finished)
}
