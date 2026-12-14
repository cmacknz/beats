// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elastic/beats/v7/libbeat/management/status"

	core "github.com/elastic/beats/v7/x-pack/libbeat/jobruntime"
)

// celProgramStatePaging is shaped like many real integrations: while
// want_more is true the page number lives in state, which is memory only,
// and the cursor advances once the pagination is complete. Restarted in the
// middle of a pagination, it starts the pagination again from the cursor.
const celProgramStatePaging = `
(has(state.page) ? int(state.page) : 0).as(page,
(has(state.cursor) && has(state.cursor.since) ? int(state.cursor.since) : 0).as(since,
get(state.url + "?since=" + string(since) + "&page=" + string(page)).as(resp, resp.Body.decode_json().as(body, {
	"events": body.items.map(i, {"message": i}),
	"page": body.more ? page + 1 : 0,
	"want_more": body.more,
	"cursor": {"since": body.more ? since : int(body.next)},
}))))
`

// sincePageAPI serves items "item-0".. after since, in pages of pageSize.
type sincePageAPI struct {
	mu        sync.Mutex
	n         int
	pageDelay time.Duration
}

func (a *sincePageAPI) add(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.n += n
}

func (a *sincePageAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.pageDelay > 0 {
		time.Sleep(a.pageDelay)
	}
	since, _ := strconv.Atoi(r.URL.Query().Get("since"))
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	a.mu.Lock()
	n := a.n
	a.mu.Unlock()
	off := since + page*pageSize
	end := min(off+pageSize, n)
	items := []string{}
	for i := off; i < end; i++ {
		items = append(items, fmt.Sprintf("item-%d", i))
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items, "next": end, "more": end < n})
}

func statePagingJob(e *env, id, url string) core.Job {
	j := e.job(id, url, map[string]any{"program": celProgramStatePaging})
	j.Revision = "1"
	return j
}

// The problem parking solves. Run creates the input for every run, so a
// budget that cuts a pagination loses the page number: every run starts the
// pagination again, reports complete, and the backfill never finishes.
func TestUnparkedStatePagingMakesNoProgress(t *testing.T) {
	e := newEnv(t)
	api := &sincePageAPI{n: 100, pageDelay: 100 * time.Millisecond} // 20 pages, about 2s
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	for range 4 {
		j := statePagingJob(e, id, srv.URL)
		j.Budget = 450 * time.Millisecond
		rep := e.rt.RunOnce(context.Background(), j)
		require.NoError(t, rep.Err)
		require.True(t, rep.Complete())
		require.Equal(t, core.OutcomeMore, rep.Outcome)
	}
	seen := map[string]bool{}
	for _, m := range e.sink.messages() {
		seen[m] = true
	}
	t.Logf("4 runs delivered %d events, %d distinct of 100", len(e.sink.messages()), len(seen))
	assert.Less(t, len(seen), 50, "every run read the same first pages")
}

// Parked, the same program on the same budget finishes: the page number
// survives between runs because the input does.
func TestParkedKeepsStateBetweenRuns(t *testing.T) {
	e := newEnv(t)
	api := &sincePageAPI{n: 100, pageDelay: 100 * time.Millisecond}
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	var runs int
	for runs = 1; runs <= 20; runs++ {
		j := statePagingJob(e, id, srv.URL)
		j.Budget = 450 * time.Millisecond
		rep := e.rt.RunParked(context.Background(), j)
		require.NoError(t, rep.Err)
		require.True(t, rep.Complete(), "%+v", rep)
		require.True(t, rep.Parked)
		t.Logf("run %d: outcome=%s published=%d continued=%v duration=%s", runs, rep.Outcome, rep.Published, rep.Continued, rep.Duration)
		// Origin is where the input started reading, and stays so; whether
		// a run continued the parked input is its own flag.
		assert.Equal(t, core.OriginInitial, rep.Progress.Origin)
		assert.Equal(t, runs > 1, rep.Continued)
		if rep.Outcome == core.OutcomeExhausted {
			break
		}
	}
	assert.Greater(t, runs, 3, "the backfill took several runs")
	assertExactlyOnce(t, e.sink.messages(), 100)
	assert.Equal(t, 1, e.rt.Parked())

	// The next interval: new data only.
	api.add(7)
	rep := e.rt.RunParked(context.Background(), statePagingJob(e, id, srv.URL))
	require.NoError(t, rep.Err)
	assert.EqualValues(t, 7, rep.Published)
	assertExactlyOnce(t, e.sink.messages(), 107)
}

// Losing the session is a restart: the next run creates the input again
// and resumes from the stored cursor. So is a new revision of the job.
func TestParkedSessionLostResumesFromCursor(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{}
	api.add(23)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)
	job := func(revision string) core.Job {
		j := e.job(id, srv.URL, nil)
		j.Revision = revision
		return j
	}

	rep := e.rt.RunParked(context.Background(), job("1"))
	require.NoError(t, rep.Err)
	require.True(t, rep.Parked)
	assert.EqualValues(t, 23, rep.Published)

	require.True(t, e.rt.Evict(id))
	assert.Zero(t, e.rt.Parked())
	api.add(4)
	rep = e.rt.RunParked(context.Background(), job("1"))
	require.NoError(t, rep.Err)
	assert.Equal(t, core.OriginCheckpoint, rep.Progress.Origin)
	assert.False(t, rep.Continued)
	assert.EqualValues(t, 4, rep.Published)

	api.add(3)
	rep = e.rt.RunParked(context.Background(), job("2"))
	require.NoError(t, rep.Err)
	assert.Equal(t, core.OriginCheckpoint, rep.Progress.Origin, "a new revision gets a new input")
	assert.EqualValues(t, 3, rep.Published)
	assert.Equal(t, 1, e.rt.Parked())
	assertExactlyOnce(t, e.sink.messages(), 30)
}

// A run that is stopped does not stay parked: its input is somewhere in the
// middle of a cycle. What it published is drained, and the next run starts
// from the stored cursor.
func TestParkedStopClosesSession(t *testing.T) {
	e := newEnv(t)
	api := &pagedAPI{pageDelay: 50 * time.Millisecond}
	api.add(200)
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)
	job := func() core.Job {
		j := e.job(id, srv.URL, nil)
		j.Revision = "1"
		return j
	}

	// A slow destination: most of what the run published is ACKed, and its
	// cursor written, after the stop.
	e.sink.delay = 300 * time.Millisecond
	ctx, stop := context.WithCancel(context.Background())
	time.AfterFunc(500*time.Millisecond, stop)
	rep := e.rt.RunParked(ctx, job())
	e.sink.delay = 0
	assert.True(t, rep.Cancelled)
	assert.False(t, rep.Parked)
	assert.True(t, rep.Drained, "%+v", rep)
	assert.True(t, rep.Persisted, "%+v", rep)
	assert.NoError(t, rep.Err)
	assert.Zero(t, e.rt.Parked())
	assert.Greater(t, rep.Published, int64(0))

	rep = e.rt.RunParked(context.Background(), job())
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete())
	assert.Equal(t, core.OriginCheckpoint, rep.Progress.Origin)
	assertNoLossOnePageRepeated(t, e.sink.messages(), 200)
}

// A parked input that has nothing to do makes no request to the state
// store: it already holds its cursor. An unparked run reloads it every time.
func TestParkedIdleRunMakesNoStoreRequests(t *testing.T) {
	e := newEnv(t)
	target, err := url.Parse(e.store.URL)
	require.NoError(t, err)
	var requests atomic.Int64
	proxy := httputil.NewSingleHostReverseProxy(target)
	esProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		proxy.ServeHTTP(w, r)
	}))
	defer esProxy.Close()
	e.store.URL = esProxy.URL

	api := &pagedAPI{}
	api.add(23)
	srv := httptest.NewServer(api)
	defer srv.Close()

	parkedID, unparkedID := uniqueID(t)+"-p", uniqueID(t)+"-u"
	require.NoError(t, e.rt.RunParked(context.Background(), e.job(parkedID, srv.URL, nil)).Err)
	require.NoError(t, e.rt.RunOnce(context.Background(), e.job(unparkedID, srv.URL, nil)).Err)

	requests.Store(0)
	rep := e.rt.RunParked(context.Background(), e.job(parkedID, srv.URL, nil))
	require.NoError(t, rep.Err)
	require.True(t, rep.Complete())
	require.Zero(t, rep.Published)
	parked := requests.Swap(0)

	rep = e.rt.RunOnce(context.Background(), e.job(unparkedID, srv.URL, nil))
	require.NoError(t, rep.Err)
	require.Zero(t, rep.Published)
	unparked := requests.Load()

	t.Logf("state store requests of an idle run: parked %d (%s), unparked %d", parked, rep.Duration, unparked)
	assert.Zero(t, parked)
	assert.Positive(t, unparked)
}

// A destination that accepts nothing must not hold a run past its budget,
// hard stop and drain timeout: the input may be blocked publishing into a
// full queue when the run is cancelled.
func TestStuckDestinationDoesNotHoldTheRun(t *testing.T) {
	for _, parked := range []bool{false, true} {
		t.Run(fmt.Sprintf("parked=%v", parked), func(t *testing.T) {
			e := newEnv(t)
			api := &pagedAPI{}
			api.add(6000) // more than the transport's 3200-event client queue
			srv := httptest.NewServer(api)
			defer srv.Close()
			e.sink.delay = time.Hour

			j := e.job(uniqueID(t), srv.URL, map[string]any{"max_executions": 5000})
			j.Budget = 2 * time.Second // long enough for the queue to fill
			j.HardStop = 300 * time.Millisecond
			j.DrainTimeout = time.Second

			done := make(chan core.Report, 1)
			start := time.Now()
			go func() {
				if parked {
					done <- e.rt.RunParked(context.Background(), j)
				} else {
					done <- e.rt.RunOnce(context.Background(), j)
				}
			}()
			select {
			case rep := <-done:
				t.Logf("returned after %s: published=%d acked=%d drained=%v err=%v", time.Since(start), rep.Published, rep.Acked, rep.Drained, rep.Err)
				assert.False(t, rep.Complete())
				assert.True(t, rep.Cancelled, "the hard stop cut the run")
				assert.False(t, rep.Drained)
				assert.False(t, rep.Parked)
				assert.Zero(t, rep.Acked)
				assert.Less(t, time.Since(start), 5*time.Second)
			case <-time.After(15 * time.Second):
				t.Fatal("the run did not return")
			}
		})
	}
}

// Run parks an input whose plugin says it is Stateful, and no other: the
// host does not choose.
func TestRunParksStatefulInputs(t *testing.T) {
	e := newEnv(t)
	api := &sincePageAPI{n: 100, pageDelay: 100 * time.Millisecond}
	srv := httptest.NewServer(api)
	defer srv.Close()
	id := uniqueID(t)

	for run := 1; run <= 20; run++ {
		j := statePagingJob(e, id, srv.URL)
		j.Budget = 450 * time.Millisecond
		rep := e.rt.Run(context.Background(), j)
		require.NoError(t, rep.Err)
		require.True(t, rep.Parked, "cel is stateful")
		if rep.Outcome == core.OutcomeExhausted {
			break
		}
	}
	assertExactlyOnce(t, e.sink.messages(), 100)
}

// A run that delivered and saved everything is Complete even when the input
// could not do its work. The report carries the input's own status, so a
// source that rejects every request does not look like one with no data.
func TestReportCarriesInputHealth(t *testing.T) {
	e := newEnv(t)
	var reject atomic.Bool
	reject.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reject.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":["ok"]}`))
	}))
	defer srv.Close()
	// The usual integration shape: a failed request becomes one error event.
	// CEL reports itself running again when it next publishes events.
	program := `get(state.url).as(resp, resp.StatusCode == 200 ?
		{"events": resp.Body.decode_json().items.map(i, {"message": i}), "want_more": false}
	:
		{"events": {"error": {"code": string(resp.StatusCode), "message": "GET: " + string(resp.Body)}}, "want_more": false})`

	for _, parked := range []bool{false, true} {
		reject.Store(true)
		j := e.job(uniqueID(t), srv.URL, map[string]any{"program": program})
		run := e.rt.RunOnce
		if parked {
			run = e.rt.RunParked
		}
		rep := run(context.Background(), j)
		t.Logf("parked=%v, source rejects: complete=%v outcome=%s health=%s %q", parked, rep.Complete(), rep.Outcome, rep.Health.Status, rep.Health.Message)
		assert.True(t, rep.Complete(), "the error event was delivered")
		assert.Equal(t, status.Degraded, rep.Health.Status)
		assert.False(t, rep.Health.Healthy())
		assert.Contains(t, rep.Health.Message, "401")

		reject.Store(false)
		rep = run(context.Background(), j)
		assert.True(t, rep.Complete())
		assert.Equal(t, status.Running, rep.Health.Status, "the input recovered")
		assert.True(t, rep.Health.Healthy())
	}
}
