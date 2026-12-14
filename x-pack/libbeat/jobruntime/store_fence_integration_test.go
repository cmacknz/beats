// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elastic/beats/v7/libbeat/statestore"
)

// These tests need the Elasticsearch at JOBRUNTIME_ES_URL (elastic/changeme).
// Each uses its own agentless-state-<name> index.

const cursorKey = "filebeat::cel::cursor"

// A run holding an older fence cannot write a key a newer run has written;
// the same run can write it again.
func TestFencedStoreRefusesOlderWrites(t *testing.T) {
	s := storeSettings(t)
	name := uniqueStoreName("fence-write")
	_, owner := openStore(t, s, name, "a5", 5)
	staleJS, stale := openStore(t, s, name, "a4", 4)

	require.NoError(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 300}))
	err := stale.Set(cursorKey, cursorValue{By: "stale", N: 100})
	require.ErrorIs(t, err, ErrFenced)
	assert.True(t, staleJS.observation().fenced)

	require.NoError(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 310}), "the same fence writes again")
	v, ok := getCursor(t, owner, cursorKey)
	require.True(t, ok)
	assert.Equal(t, cursorValue{By: "owner", N: 310}, v)

	_, next := openStore(t, s, name, "a6", 6)
	require.NoError(t, next.Set(cursorKey, cursorValue{By: "next", N: 320}), "a newer fence takes over")
	require.ErrorIs(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 330}), ErrFenced)
}

// A run holding an older fence cannot delete a key a newer run has written,
// and a delete by the owner hides the key from Get, Has and Each.
func TestFencedStoreRefusesOlderDeletes(t *testing.T) {
	s := storeSettings(t)
	name := uniqueStoreName("fence-delete")
	_, owner := openStore(t, s, name, "a5", 5)
	staleJS, stale := openStore(t, s, name, "a4", 4)

	require.NoError(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 300}))
	require.NoError(t, owner.Set("other", cursorValue{By: "owner", N: 1}))

	require.ErrorIs(t, stale.Remove(cursorKey), ErrFenced)
	assert.True(t, staleJS.observation().fenced)
	_, ok := getCursor(t, owner, cursorKey)
	assert.True(t, ok, "the stale run's delete was refused")

	require.NoError(t, owner.Remove(cursorKey))
	_, ok = getCursor(t, owner, cursorKey)
	assert.False(t, ok)
	has, err := owner.Has(cursorKey)
	require.NoError(t, err)
	assert.False(t, has)
	assert.Equal(t, []string{"other"}, keys(t, owner))

	// The owner can write the key again after deleting it.
	require.NoError(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 400}))
	_, ok = getCursor(t, owner, cursorKey)
	assert.True(t, ok)
}

// The reason deletes write tombstones. Elasticsearch forgets the version of a
// deleted document after index.gc_deletes, so a plain delete stops fencing
// the key; a tombstone keeps fencing it.
func TestTombstoneOutlivesGCDeletes(t *testing.T) {
	s := storeSettings(t)

	t.Run("control: a deleted document loses its fence", func(t *testing.T) {
		index := "agentless-state-" + uniqueStoreName("fence-gc-control")
		createWithShortGCDeletes(t, s.URL, index)
		doc := "/" + index + "/_doc/k"
		require.Equal(t, http.StatusCreated, esDo(t, s.URL, http.MethodPut, doc+"?version=5&version_type=external_gte", `{"v":{"by":"owner"}}`, nil))
		require.Equal(t, http.StatusOK, esDo(t, s.URL, http.MethodDelete, doc+"?version=5&version_type=external_gte", "", nil))
		require.Equal(t, http.StatusConflict, esDo(t, s.URL, http.MethodPut, doc+"?version=4&version_type=external_gte", `{"v":{"by":"stale"}}`, nil),
			"right after the delete the fence holds")
		expireDeletes(t, s.URL, index)
		assert.Equal(t, http.StatusCreated, esDo(t, s.URL, http.MethodPut, doc+"?version=4&version_type=external_gte", `{"v":{"by":"stale"}}`, nil),
			"after gc_deletes the stale write recreates the document")
	})

	t.Run("tombstone keeps the fence", func(t *testing.T) {
		name := uniqueStoreName("fence-gc")
		index := "agentless-state-" + name
		createWithShortGCDeletes(t, s.URL, index)
		_, owner := openStore(t, s, name, "a5", 5)
		_, stale := openStore(t, s, name, "a4", 4)

		require.NoError(t, owner.Set(cursorKey, cursorValue{By: "owner", N: 300}))
		require.NoError(t, owner.Remove(cursorKey))
		expireDeletes(t, s.URL, index)

		require.ErrorIs(t, stale.Set(cursorKey, cursorValue{By: "stale", N: 100}), ErrFenced)
		require.ErrorIs(t, stale.Remove(cursorKey), ErrFenced)
		_, ok := getCursor(t, owner, cursorKey)
		assert.False(t, ok)
		assert.NotContains(t, keys(t, owner), cursorKey)
	})
}

// Documents written without a fence carry Elasticsearch's own version, which
// counts their writes. A fence below it is refused, so fences must start
// above it: a fence from the assignment time in milliseconds is.
func TestFenceMustExceedUnfencedVersions(t *testing.T) {
	s := storeSettings(t)
	name := uniqueStoreName("fence-migrate")
	_, unfenced := openStore(t, s, name, "a0", 0)
	for i := range 3 {
		require.NoError(t, unfenced.Set(cursorKey, cursorValue{By: "unfenced", N: i}))
	}

	_, small := openStore(t, s, name, "a1", 2)
	require.ErrorIs(t, small.Set(cursorKey, cursorValue{By: "small", N: 9}), ErrFenced, "version 3 > fence 2")

	_, timed := openStore(t, s, name, "a2", time.Now().UnixMilli())
	require.NoError(t, timed.Set(cursorKey, cursorValue{By: "timed", N: 10}))
	v, ok := getCursor(t, timed, cursorKey)
	require.True(t, ok)
	assert.Equal(t, "timed", v.By)
}

// Old tombstones are swept when a fenced store opens; recent ones are kept.
func TestTombstonesAreSwept(t *testing.T) {
	s := storeSettings(t)
	name := uniqueStoreName("fence-sweep")
	index := "agentless-state-" + name
	_, owner := openStore(t, s, name, "a5", 5)
	require.NoError(t, owner.Set("gone", cursorValue{N: 1}))
	require.NoError(t, owner.Set("kept", cursorValue{N: 2}))
	require.NoError(t, owner.Remove("gone"))
	esDo(t, s.URL, http.MethodPost, "/"+index+"/_refresh", "", nil)
	time.Sleep(50 * time.Millisecond)

	// The default TTL (a day) keeps a tombstone written just now.
	openStore(t, s, name, "a6", 6)
	assert.Equal(t, http.StatusOK, esDo(t, s.URL, http.MethodGet, "/"+index+"/_doc/gone", "", nil))

	short := s
	short.TombstoneTTL = 10 * time.Millisecond
	_, next := openStore(t, short, name, "a7", 7)
	assert.Equal(t, http.StatusNotFound, esDo(t, s.URL, http.MethodGet, "/"+index+"/_doc/gone", "", nil))
	assert.Equal(t, []string{"kept"}, keys(t, next))
}

// Two runs with different fences write and delete the same keys at the same
// time over their own connections. The newer run never fails, and every key
// ends as the newer run left it, whatever the interleaving.
func TestFencedStoreConcurrentOwners(t *testing.T) {
	s := storeSettings(t)
	name := uniqueStoreName("fence-race")
	const (
		nKeys = 10
		nOps  = 40
		fence = 1000
	)
	_, older := openStore(t, s, name, "old", fence)
	_, newer := openStore(t, s, name, "new", fence+1)

	type op struct {
		remove bool
		n      int
	}
	var (
		wg        sync.WaitGroup
		start     = make(chan struct{})
		newerLast [nKeys]op
		olderOK   [nKeys]int
		olderRefd [nKeys]int
	)
	run := func(st *statestore.Store, by string, seed uint64, record func(k int, o op, err error)) {
		defer wg.Done()
		rng := rand.New(rand.NewPCG(seed, seed))
		<-start
		for i := range nOps * nKeys {
			k := i % nKeys
			o := op{remove: rng.IntN(3) == 0, n: i}
			key := fmt.Sprintf("key-%d", k)
			var err error
			if o.remove {
				err = st.Remove(key)
			} else {
				err = st.Set(key, cursorValue{By: by, N: o.n})
			}
			record(k, o, err)
		}
	}
	wg.Add(2)
	go run(newer, "newer", 1, func(k int, o op, err error) {
		assert.NoError(t, err, "the newer run is never refused")
		newerLast[k] = o
	})
	go run(older, "older", 2, func(k int, _ op, err error) {
		switch {
		case err == nil:
			olderOK[k]++
		case errors.Is(err, ErrFenced):
			olderRefd[k]++
		default:
			assert.NoError(t, err)
		}
	})
	close(start)
	wg.Wait()

	for k := range nKeys {
		key := fmt.Sprintf("key-%d", k)
		v, ok := getCursor(t, newer, key)
		if newerLast[k].remove {
			assert.False(t, ok, "%s: the newer run deleted it last", key)
		} else if assert.True(t, ok, "%s: the newer run wrote it last", key) {
			assert.Equal(t, cursorValue{By: "newer", N: newerLast[k].n}, v, key)
		}
		// Once the newer run has touched a key, the older run can't.
		require.ErrorIs(t, older.Set(key, cursorValue{By: "older"}), ErrFenced, key)
		require.ErrorIs(t, older.Remove(key), ErrFenced, key)
	}
	var ok, refused int
	for k := range nKeys {
		ok += olderOK[k]
		refused += olderRefd[k]
	}
	t.Logf("older run during the race: %d operations accepted (before the newer run reached the key), %d refused", ok, refused)
}

func keys(t *testing.T, st *statestore.Store) []string {
	t.Helper()
	var ks []string
	require.NoError(t, st.Each(func(k string, _ statestore.ValueDecoder) (bool, error) {
		ks = append(ks, k)
		return true, nil
	}))
	return ks
}

// createWithShortGCDeletes creates the index (the agentless template applies)
// with index.gc_deletes at 1s, so a test can wait it out.
func createWithShortGCDeletes(t *testing.T, esURL, index string) {
	t.Helper()
	require.Equal(t, http.StatusOK, esDo(t, esURL, http.MethodPut, "/"+index, `{"settings":{"index.gc_deletes":"1s"}}`, nil))
}

// expireDeletes waits past gc_deletes and makes Elasticsearch prune the
// versions of deleted documents, which it does on refresh and flush.
func expireDeletes(t *testing.T, esURL, index string) {
	t.Helper()
	time.Sleep(2 * time.Second)
	esDo(t, esURL, http.MethodPut, "/"+index+"/_doc/unrelated", `{"v":{}}`, nil)
	esDo(t, esURL, http.MethodPost, "/"+index+"/_refresh", "", nil)
	esDo(t, esURL, http.MethodPost, "/"+index+"/_flush", "", nil)
}
