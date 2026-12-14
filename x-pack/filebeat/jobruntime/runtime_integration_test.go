// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"

	v2 "github.com/elastic/beats/v7/filebeat/input/v2"
	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/statestore"
	conf "github.com/elastic/beats/v7/pkg/config"
	"github.com/elastic/beats/v7/pkg/logp"
	"github.com/elastic/beats/v7/pkg/logp/logptest"
	"github.com/elastic/beats/v7/pkg/paths"
	"github.com/elastic/beats/v7/x-pack/filebeat/input/awss3"
	"github.com/elastic/beats/v7/x-pack/filebeat/input/cel"
	core "github.com/elastic/beats/v7/x-pack/libbeat/jobruntime"
)

// These tests run CEL as bounded jobs against a paged HTTP API, with the
// cursor in a real Elasticsearch. Set JOBRUNTIME_ES_URL (and optionally
// JOBRUNTIME_ES_USER / JOBRUNTIME_ES_PASSWORD, default elastic/changeme):
//
//	docker run -d -p 127.0.0.1:19200:9200 -e discovery.type=single-node \
//	  -e ELASTIC_PASSWORD=changeme -e xpack.security.http.ssl.enabled=false \
//	  docker.elastic.co/elasticsearch/elasticsearch:9.2.0
//	JOBRUNTIME_ES_URL=http://localhost:19200 go test ./x-pack/filebeat/jobruntime/

const pageSize = 5

// celProgram pages through the API with an offset cursor. It sets
// want_more while the API says there is more, so one run reads every page
// that exists unless its budget runs out first.
const celProgram = `
state.url.parse_url().with_replace({
	"RawQuery": "offset=" + string(has(state.cursor) && has(state.cursor.offset) ? int(state.cursor.offset) : 0),
}).format_url().as(u, get(u)).as(resp, resp.Body.decode_json().as(body, {
	"events": body.items.map(i, {"message": i}),
	"cursor": {"offset": body.next},
	"want_more": body.more,
}))
`

// pagedAPI serves items "item-0".. in pages of pageSize. Items can be added
// while it runs, like a real API receiving new data.
type pagedAPI struct {
	mu        sync.Mutex
	items     []string
	pageDelay time.Duration
	requests  atomic.Int64
}

func (a *pagedAPI) add(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for range n {
		a.items = append(a.items, fmt.Sprintf("item-%d", len(a.items)))
	}
}

func (a *pagedAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.requests.Add(1)
	if a.pageDelay > 0 {
		time.Sleep(a.pageDelay)
	}
	off, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	a.mu.Lock()
	end := min(off+pageSize, len(a.items))
	page := []string{}
	if off < end {
		page = append(page, a.items[off:end]...)
	}
	more := end < len(a.items)
	a.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"items": page, "next": end, "more": more})
}

// sink is the consumer: it records every message it accepted, in order, and
// can be slowed down or made to fail.
// sinkDelayKey, set on a run's ConsumeLogs context through Job.Decorate,
// delays that run's deliveries only.
type sinkDelayKey struct{}

func withSinkDelay(d time.Duration) func(context.Context) context.Context {
	return func(ctx context.Context) context.Context { return context.WithValue(ctx, sinkDelayKey{}, d) }
}

type sink struct {
	mu       sync.Mutex
	accepted []string
	delay    time.Duration
	fail     func(batch []string) error
}

func (s *sink) consumer() consumer.Logs {
	c, _ := consumer.NewLogs(func(ctx context.Context, ld plog.Logs) error {
		var batch []string
		rls := ld.ResourceLogs()
		for i := range rls.Len() {
			sls := rls.At(i).ScopeLogs()
			for j := range sls.Len() {
				lrs := sls.At(j).LogRecords()
				for k := range lrs.Len() {
					v, _ := lrs.At(k).Body().Map().Get("message")
					batch = append(batch, v.Str())
				}
			}
		}
		delay := s.delay
		if d, ok := ctx.Value(sinkDelayKey{}).(time.Duration); ok {
			delay = d
		}
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.fail != nil {
			if err := s.fail(batch); err != nil {
				return err
			}
		}
		s.accepted = append(s.accepted, batch...)
		return nil
	})
	return c
}

func (s *sink) messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.accepted...)
}

type env struct {
	t     *testing.T
	store core.StoreSettings
	info  beat.Info
	rt    *Runtime
	sink  *sink
	log   *logp.Logger
}

var testPlugins = map[string]PluginFactory{
	"cel": func(log *logp.Logger, store statestore.States) v2.Plugin { return cel.Plugin(log, store) },
	"aws-s3": func(log *logp.Logger, store statestore.States) v2.Plugin {
		return awss3.PluginV2(log, store, paths.New())
	},
}

func newEnv(t *testing.T) *env {
	t.Helper()
	esURL := os.Getenv("JOBRUNTIME_ES_URL")
	if esURL == "" {
		t.Skip("JOBRUNTIME_ES_URL not set")
	}
	log := logptest.NewTestingLogger(t, "")
	s := &sink{}
	info := beat.Info{
		Beat: "filebeat", IndexPrefix: "filebeat", Version: "9.4.0",
		Name: "worker", Hostname: "worker", Logger: log,
	}
	rt, err := New(core.Settings{Info: info, Consumer: s.consumer()}, testPlugins)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rt.Close() })
	return &env{t: t, store: core.StoreSettings{URL: esURL, APIKey: apiKey(t, esURL)}, rt: rt, info: info, sink: s, log: log}
}

func apiKey(t *testing.T, esURL string) string {
	user, pass := os.Getenv("JOBRUNTIME_ES_USER"), os.Getenv("JOBRUNTIME_ES_PASSWORD")
	if user == "" {
		user, pass = "elastic", "changeme"
	}
	req, _ := http.NewRequest(http.MethodPost, esURL+"/_security/api_key", bytes.NewBufferString(`{"name":"jobruntime-test"}`))
	req.SetBasicAuth(user, pass)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	var raw map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&raw))
	id, _ := raw["id"].(string)
	key, _ := raw["api_key"].(string)
	require.NotEmpty(t, key, "create API key: %v", raw)
	return id + ":" + key
}

func (e *env) job(id, url string, extra map[string]any) core.Job {
	m := map[string]any{
		"type":           "cel",
		"interval":       "1m",
		"resource.url":   url,
		"program":        celProgram,
		"max_executions": 1000,
		"processors": []any{
			map[string]any{"add_fields": map[string]any{"target": "data_stream", "fields": map[string]any{
				"type": "logs", "dataset": "proto.items", "namespace": "default",
			}}},
		},
	}
	for k, v := range extra {
		m[k] = v
	}
	return core.Job{ID: id, AssignmentID: id + "-" + strconv.FormatInt(time.Now().UnixNano(), 36), Config: conf.MustNewConfigFrom(m), Store: e.store, DrainTimeout: 10 * time.Second}
}

func uniqueID(t *testing.T) string {
	return "proto-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// assertExactlyOnce checks every item of the API was accepted exactly once.
func assertExactlyOnce(t *testing.T, got []string, n int) {
	t.Helper()
	seen := map[string]int{}
	for _, m := range got {
		seen[m]++
	}
	for i := range n {
		assert.Equalf(t, 1, seen[fmt.Sprintf("item-%d", i)], "item-%d", i)
	}
	assert.Len(t, got, n, "no extra or duplicate messages")
}

func TestRunExhaustsAndResumes(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{}
	api.add(23)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	rep := e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete(), "%+v", rep)
	assert.Equal(t, core.OutcomeExhausted, rep.Outcome)
	assert.Equal(t, int64(23), rep.Published)
	assert.Equal(t, int64(23), rep.Acked)
	assert.Equal(t, core.OriginInitial, rep.Progress.Origin)
	assert.Equal(t, core.PhaseLive, rep.Progress.Phase)
	assert.False(t, rep.Progress.LastCheckpoint.IsZero())
	assertExactlyOnce(t, e.sink.messages(), 23)

	// Nothing new: the next run resumes from the stored cursor and
	// publishes nothing.
	rep = e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete(), "%+v", rep)
	assert.Equal(t, int64(0), rep.Published)
	assert.Equal(t, core.OriginCheckpoint, rep.Progress.Origin)
	assert.False(t, rep.Progress.OriginTime.IsZero())

	// New data arrives between runs: the next run picks up only that.
	api.add(7)
	rep = e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete(), "%+v", rep)
	assert.Equal(t, int64(7), rep.Published)
	assertExactlyOnce(t, e.sink.messages(), 30)

	// And the cursor of that last run was persisted: nothing is sent again.
	rep = e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.Equal(t, int64(0), rep.Published, "the previous run's cursor was persisted")
	assertExactlyOnce(t, e.sink.messages(), 30)
}

func TestBudgetSplitsBackfillAcrossRuns(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{pageDelay: 100 * time.Millisecond}
	api.add(100) // 20 pages, about 2s
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	var runs int
	for runs = 1; runs <= 20; runs++ {
		j := e.job(id, srv.URL, nil)
		j.Budget = 450 * time.Millisecond
		rep := e.rt.Run(context.Background(), j)
		require.NoError(t, rep.Err)
		require.True(t, rep.Complete(), "%+v", rep)
		t.Logf("run %d: outcome=%s reason=%q published=%d duration=%s phase=%s", runs, rep.Outcome, rep.Reason, rep.Published, rep.Duration, rep.Progress.Phase)
		if rep.Outcome == core.OutcomeExhausted {
			assert.Equal(t, core.PhaseLive, rep.Progress.Phase)
			break
		}
		assert.Equal(t, core.OutcomeMore, rep.Outcome)
		assert.Equal(t, "budget spent", rep.Reason)
		assert.Equal(t, core.PhaseBackfill, rep.Progress.Phase)
		assert.Less(t, rep.Duration, time.Second, "a run stops at the first safe point after its budget")
	}
	assert.Greater(t, runs, 3, "the backfill took several runs")
	assertExactlyOnce(t, e.sink.messages(), 100)
}

func TestDeliveryFailureKeepsCursor(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{}
	api.add(40)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	// The destination refuses everything after the first 12 events.
	var accepted atomic.Int64
	e.sink.fail = func(batch []string) error {
		if accepted.Load()+int64(len(batch)) > 12 {
			return errors.New("destination unavailable")
		}
		accepted.Add(int64(len(batch)))
		return nil
	}
	rep := e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	assert.False(t, rep.Complete())
	require.Error(t, rep.Err)
	assert.False(t, rep.Drained)
	assert.True(t, rep.Persisted, "the cursor writes that happened succeeded")
	t.Logf("failed run: published=%d acked=%d err=%v", rep.Published, rep.Acked, rep.Err)
	firstRun := len(e.sink.messages())

	// The destination recovers. The next run starts from the last cursor
	// whose events were all ACKed. CEL puts the page's cursor on the page's
	// last event, so when the destination accepted part of a page before
	// failing, that part is sent again: at-least-once, as in Filebeat.
	// Nothing is lost, and only the partial page repeats.
	e.sink.fail = nil
	rep = e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete(), "%+v", rep)
	got := e.sink.messages()
	seen := map[string]int{}
	for _, m := range got {
		seen[m]++
	}
	dups := 0
	for i := range 40 {
		c := seen[fmt.Sprintf("item-%d", i)]
		assert.NotZerof(t, c, "item-%d lost", i)
		dups += max(c-1, 0)
	}
	assert.Less(t, dups, pageSize, "only the partially delivered page repeats")
	assert.Equal(t, firstRun%pageSize, dups, "the repeated events are those of the partial page")
}

func TestStopMidRunDrains(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{pageDelay: 50 * time.Millisecond}
	api.add(200)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)
	e.sink.delay = 200 * time.Millisecond // a slow destination, so events are in flight at the stop

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(700*time.Millisecond, cancel)
	rep := e.rt.Run(ctx, e.job(id, srv.URL, nil))
	t.Logf("stopped run: %+v", rep)
	assert.True(t, rep.Cancelled)
	assert.True(t, rep.Drained, "events published before the stop were delivered")
	assert.True(t, rep.Persisted)
	assert.Equal(t, rep.Published, rep.Acked)
	assert.Greater(t, rep.Published, int64(0))
	assert.Less(t, rep.Published, int64(200))

	e.sink.delay = 0
	rep = e.rt.Run(context.Background(), e.job(id, srv.URL, nil))
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete(), "%+v", rep)
	// CEL sends a page's cursor with its last event. A stop in the middle
	// of publishing a page delivers the start of that page without its
	// cursor, so the next run sends those events again: at-least-once.
	// Nothing else may repeat.
	assertNoLossOnePageRepeated(t, e.sink.messages(), 200)
}

// assertNoLossOnePageRepeated checks every item arrived, and that any repeats
// are the start of a single page: fewer than a page, from a page boundary.
func assertNoLossOnePageRepeated(t *testing.T, got []string, n int) {
	t.Helper()
	seen := map[string]int{}
	for _, m := range got {
		seen[m]++
	}
	var repeated []int
	for i := range n {
		c := seen[fmt.Sprintf("item-%d", i)]
		assert.GreaterOrEqualf(t, c, 1, "item-%d lost", i)
		assert.LessOrEqualf(t, c, 2, "item-%d", i)
		if c == 2 {
			repeated = append(repeated, i)
		}
	}
	assert.Len(t, got, n+len(repeated), "no messages outside the items")
	if len(repeated) == 0 {
		return
	}
	t.Logf("repeated after the stop: items %d-%d (a partly published page)", repeated[0], repeated[len(repeated)-1])
	assert.Less(t, len(repeated), pageSize, "less than one page repeated")
	assert.Zero(t, repeated[0]%pageSize, "the repeats start at a page boundary")
	assert.Equal(t, len(repeated)-1, repeated[len(repeated)-1]-repeated[0], "the repeats are contiguous")
}

func TestFencedRunCannotMoveCursor(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{}
	api.add(10)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	// The current owner (fence 2) runs.
	j := e.job(id, srv.URL, nil)
	j.Store.Fence = 2
	rep := e.rt.Run(context.Background(), j)
	require.NoError(t, rep.Err)
	require.True(t, rep.Complete())

	// A stale worker still holding an older assignment (fence 1) runs from
	// an empty cursor view. Its cursor writes are refused.
	api.add(5)
	stale := e.job(id, srv.URL, nil)
	stale.Store.Fence = 1
	rep = e.rt.Run(context.Background(), stale)
	assert.True(t, rep.Fenced)
	assert.False(t, rep.Persisted)
	assert.False(t, rep.Complete())
	require.ErrorIs(t, rep.Err, core.ErrFenced)

	// The owner's cursor was not moved by the stale run: its next run reads
	// the 5 new items (which the stale run also sent: at-least-once).
	j = e.job(id, srv.URL, nil)
	j.Store.Fence = 3
	rep = e.rt.Run(context.Background(), j)
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete())
	assert.Equal(t, int64(5), rep.Published)
}

func TestConcurrentJobsAreIndependent(t *testing.T) {
	e := newEnv(t)
	const jobs = 8
	var wg sync.WaitGroup
	sinks := make([]*sink, jobs)
	for i := range jobs {
		api := &pagedAPI{pageDelay: 10 * time.Millisecond}
		api.add(30 + i)
		srv := httptest.NewServer(api)
		defer srv.Close()
		sinks[i] = &sink{}
		rt, err := New(core.Settings{Info: e.info, Consumer: sinks[i].consumer()}, testPlugins)
		require.NoError(t, err)
		id := fmt.Sprintf("%s-%d", uniqueID(t), i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2 {
				j := e.job(id, srv.URL, nil)
				j.Budget = 100 * time.Millisecond
				for {
					rep := rt.Run(context.Background(), j)
					if !assert.NoError(t, rep.Err) || !assert.True(t, rep.Complete()) {
						return
					}
					if rep.Outcome == core.OutcomeExhausted {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	for i := range jobs {
		assertExactlyOnce(t, sinks[i].messages(), 30+i)
	}
}

func TestEventsCarryInputProcessing(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{}
	api.add(3)
	srv := httptest.NewServer(api)
	defer srv.Close()

	var got []map[string]any
	var mu sync.Mutex
	c, _ := consumer.NewLogs(func(_ context.Context, ld plog.Logs) error {
		mu.Lock()
		defer mu.Unlock()
		lrs := ld.ResourceLogs().At(0).ScopeLogs().At(0)
		assert.Equal(t, "bodymap", func() string { v, _ := lrs.Scope().Attributes().Get("elastic.mapping.mode"); return v.Str() }())
		for k := range lrs.LogRecords().Len() {
			lr := lrs.LogRecords().At(k)
			ds, _ := lr.Attributes().Get("data_stream.dataset")
			body := lr.Body().Map().AsRaw()
			body["_attr_dataset"] = ds.Str()
			got = append(got, body)
		}
		return nil
	})
	rt, err := New(core.Settings{Info: e.info, Consumer: c}, testPlugins)
	require.NoError(t, err)
	rep := rt.Run(context.Background(), e.job(uniqueID(t), srv.URL, map[string]any{
		"tags":     []string{"forwarded", "preserve_original_event"},
		"pipeline": "logs-proto.items-1.0.0",
	}))
	require.NoError(t, rep.Err)
	require.Len(t, got, 3)
	ev := got[0]
	assert.Equal(t, "proto.items", ev["_attr_dataset"], "data_stream routing attribute")
	assert.Equal(t, []any{"forwarded", "preserve_original_event"}, ev["tags"])
	assert.Equal(t, map[string]any{"type": "cel"}, ev["input"])
	assert.Contains(t, ev, "ecs")
	assert.Contains(t, ev, "agent")
}
