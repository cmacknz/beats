// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/elastic/beats/v7/libbeat/esleg/eslegclient"
	"github.com/elastic/beats/v7/libbeat/statestore"
	"github.com/elastic/beats/v7/libbeat/statestore/backend"
	"github.com/elastic/beats/v7/libbeat/statestore/backend/es"
	"github.com/elastic/beats/v7/pkg/logp"
)

// StoreSettings says where the job keeps its cursor: the agentless-state-*
// indices of the job's own Elasticsearch, as the Beats receivers do.
type StoreSettings struct {
	// URL of Elasticsearch.
	URL string
	// APIKey is the raw "id:key" API key, not base64 encoded.
	APIKey string
}

// jobStore is the cursor store of one run, or of one parked session. It is a
// backend.Registry over the job's Elasticsearch, closed with the run or the
// session, so no state, connection or context is shared with another job.
//
// Writes are not fenced. Inputs write state only after the events it
// describes were ACKed, so a run that overlaps a newer one of the same job
// can move state back, never ahead of what was delivered: the cost is
// events sent again, not events lost.
//
// It also observes the store for the run report: whether a checkpoint was
// found at start (progress origin), when the last cursor write succeeded
// (progress last checkpoint) and whether any write failed (persisted).
type jobStore struct {
	log  *logp.Logger
	conn *eslegclient.Connection
	ctx  context.Context

	mu         sync.Mutex // eslegclient.Connection is not safe for concurrent use
	obs        storeObservation
	registry   *statestore.Registry
	name       string
	assignment string
}

type storeObservation struct {
	found          bool      // a cursor existed when the run started
	foundUpdated   time.Time // when that cursor was last written
	lastCheckpoint time.Time // last successful write in this run
	writes         int64
	writeErr       error // first failed write
}

func openJobStore(ctx context.Context, log *logp.Logger, s StoreSettings, name, assignment string) (*jobStore, error) {
	conn, err := eslegclient.NewConnection(eslegclient.ConnectionSettings{
		URL:    s.URL,
		APIKey: s.APIKey,
	}, log)
	if err != nil {
		return nil, fmt.Errorf("state store connection: %w", err)
	}
	if err := conn.Connect(ctx); err != nil {
		return nil, fmt.Errorf("state store connect: %w", err)
	}
	js := &jobStore{log: log, conn: conn, ctx: ctx, name: name, assignment: assignment}
	js.registry = statestore.NewRegistry(backendRegistry{js})
	return js, nil
}

// States returns the statestore.States the input manager opens its store
// with. StoreKey is unique per assignment so the process-wide input-cursor
// cache never hands a run the store of an earlier run.
func (js *jobStore) States() statestore.States { return jobStates{js} }

func (js *jobStore) Close() error {
	_ = js.registry.Close()
	return js.conn.Close()
}

func (js *jobStore) observation() storeObservation {
	js.mu.Lock()
	defer js.mu.Unlock()
	return js.obs
}

// beginRun resets what is observed per run. A parked session keeps one
// store over many runs; where it started and when it last checkpointed
// stay.
func (js *jobStore) beginRun() {
	js.mu.Lock()
	defer js.mu.Unlock()
	js.obs.writes, js.obs.writeErr = 0, nil
}

// backendRegistry is the backend.Registry the statestore.Registry wraps.
// Closing it is a no-op: the connection is closed by jobStore.Close.
type backendRegistry struct{ js *jobStore }

func (r backendRegistry) Close() error { return nil }

func (r backendRegistry) Access(name string) (backend.Store, error) {
	js := r.js
	return &observedStore{js: js, inner: es.NewStore(js.ctx, js.log, js.conn, name)}, nil
}

type jobStates struct{ js *jobStore }

func (s jobStates) StoreFor(string, string) (*statestore.Store, error) {
	return s.js.registry.Get(s.js.name)
}
func (s jobStates) StoreKey(string, string) string {
	return "jobruntime::" + s.js.name + "::" + s.js.assignment
}
func (s jobStates) CleanupInterval() time.Duration { return 0 }

type observedStore struct {
	js    *jobStore
	inner backend.Store
}

func (s *observedStore) Close() error { return s.inner.Close() }

func (s *observedStore) Has(key string) (bool, error) {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	return s.inner.Has(key)
}

func (s *observedStore) Get(key string, to any) error {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	return s.inner.Get(key, to)
}

func (s *observedStore) Remove(key string) error {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	return s.inner.Remove(key)
}

// Each is how inputs load their stored state when they open the store:
// input-cursor's cursors, aws-s3's object states. Any entry means the run
// resumes from a checkpoint; input-cursor entries also say when it was
// written.
func (s *observedStore) Each(fn func(string, backend.ValueDecoder) (bool, error)) error {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	return s.inner.Each(func(key string, dec backend.ValueDecoder) (bool, error) {
		s.js.obs.found = true
		var st struct {
			Updated time.Time `struct:"updated"`
			Cursor  any       `struct:"cursor"`
		}
		// typeconv reports fields it cannot place (aws-s3 states have no
		// cursor) as an error after filling the rest; only updated matters.
		_ = dec.Decode(&st)
		if st.Updated.After(s.js.obs.foundUpdated) {
			s.js.obs.foundUpdated = st.Updated
		}
		return fn(key, dec)
	})
}

// Set writes a cursor. input-cursor calls it from its ACK handler, after
// the events carrying the cursor were accepted by the output. A failed
// write is only logged by input-cursor, so it is recorded here and fails
// the run report.
func (s *observedStore) Set(key string, value any) error {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	err := s.inner.Set(key, value)
	if err != nil {
		if s.js.obs.writeErr == nil {
			s.js.obs.writeErr = err
		}
		return err
	}
	s.js.obs.writes++
	s.js.obs.lastCheckpoint = time.Now()
	return nil
}
