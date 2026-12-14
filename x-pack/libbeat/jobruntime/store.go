// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/elastic/beats/v7/libbeat/esleg/eslegclient"
	"github.com/elastic/beats/v7/libbeat/statestore"
	"github.com/elastic/beats/v7/libbeat/statestore/backend"
	"github.com/elastic/beats/v7/libbeat/statestore/backend/es"
	"github.com/elastic/beats/v7/pkg/logp"
)

// ErrFenced is returned by a state write or delete when a newer assignment
// of the same job has written that key: this run lost the job and must not
// move its state back.
var ErrFenced = es.ErrFenced

// DefaultTombstoneTTL is how long a deleted key keeps its fence. It must be
// longer than any run can last, drain included: after it, a run that lost
// its job long ago could write the key again.
const DefaultTombstoneTTL = 24 * time.Hour

// StoreSettings says where the job keeps its cursor: the agentless-state-*
// indices of the job's own Elasticsearch, as the Beats receivers do.
type StoreSettings struct {
	// URL of Elasticsearch.
	URL string
	// APIKey is the raw "id:key" API key, not base64 encoded.
	APIKey string
	// Fence is the assignment's fencing token. Every state write and delete
	// carries it as the document's external version, and Elasticsearch
	// refuses one whose fence is lower than the one stored, so a run that
	// lost its job cannot change the state of the run that took it over.
	// It must be higher than any version already stored (documents written
	// without a fence count their writes), so the coordinator issues it
	// from the assignment time in milliseconds. Zero disables fencing.
	Fence int64
	// TombstoneTTL is how long a deleted key keeps its fence before the
	// store sweeps it. Zero means DefaultTombstoneTTL.
	TombstoneTTL time.Duration
}

// jobStore is the cursor store of one run. It is a backend.Registry over the
// job's Elasticsearch, built for the run and closed after it, so no state,
// connection or context outlives the run or is shared with another job.
//
// It also observes the store for the run report: whether a checkpoint was
// found at start (progress origin), when the last cursor write succeeded
// (progress last checkpoint) and whether any write failed (persisted).
type jobStore struct {
	log   *logp.Logger
	conn  *eslegclient.Connection
	ctx   context.Context
	fence int64
	ttl   time.Duration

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
	fenced         bool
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
	ttl := s.TombstoneTTL
	if ttl <= 0 {
		ttl = DefaultTombstoneTTL
	}
	js := &jobStore{log: log, conn: conn, ctx: ctx, fence: s.Fence, ttl: ttl, name: name, assignment: assignment}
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

// backendRegistry is the backend.Registry the statestore.Registry wraps.
// Closing it is a no-op: the connection is closed by jobStore.Close.
type backendRegistry struct{ js *jobStore }

func (r backendRegistry) Close() error { return nil }

func (r backendRegistry) Access(name string) (backend.Store, error) {
	js := r.js
	if js.fence <= 0 {
		return &observedStore{js: js, inner: es.NewStore(js.ctx, js.log, js.conn, name)}, nil
	}
	inner := es.NewFencedStore(js.ctx, js.log, js.conn, name, js.fence)
	js.mu.Lock()
	n, err := inner.SweepTombstones(js.ttl)
	js.mu.Unlock()
	if err != nil {
		js.log.Warnw("Could not sweep old state tombstones.", "error", err)
	} else if n > 0 {
		js.log.Debugw("Swept old state tombstones.", "deleted", n)
	}
	return &observedStore{js: js, inner: inner}, nil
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

// Remove deletes a key. In a fenced store it writes a tombstone carrying the
// fence, so a run that lost its job cannot delete the state of the run that
// took it over. A refused delete fails the run like a refused write; other
// failed deletes leave stale state behind, which costs reprocessing at most,
// so they are only returned.
func (s *observedStore) Remove(key string) error {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	err := s.inner.Remove(key)
	if errors.Is(err, ErrFenced) {
		s.js.obs.fenced = true
		if s.js.obs.writeErr == nil {
			s.js.obs.writeErr = err
		}
	}
	return err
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
		if errors.Is(err, ErrFenced) {
			s.js.obs.fenced = true
		}
		if s.js.obs.writeErr == nil {
			s.js.obs.writeErr = err
		}
		return err
	}
	s.js.obs.writes++
	s.js.obs.lastCheckpoint = time.Now()
	return nil
}
