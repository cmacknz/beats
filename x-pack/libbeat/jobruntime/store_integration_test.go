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
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elastic/beats/v7/libbeat/statestore"
	"github.com/elastic/beats/v7/libbeat/statestore/backend/es"
	"github.com/elastic/beats/v7/pkg/logp/logptest"
)

// storeSettings returns settings for the Elasticsearch at JOBRUNTIME_ES_URL
// (elastic/changeme) with a fresh API key, and skips the test without it.
func storeSettings(t *testing.T) StoreSettings {
	t.Helper()
	esURL := os.Getenv("JOBRUNTIME_ES_URL")
	if esURL == "" {
		t.Skip("JOBRUNTIME_ES_URL not set")
	}
	var key struct {
		ID     string `json:"id"`
		APIKey string `json:"api_key"`
	}
	esDo(t, esURL, http.MethodPost, "/_security/api_key", `{"name":"jobruntime-store-test"}`, &key)
	return StoreSettings{URL: esURL, APIKey: key.ID + ":" + key.APIKey}
}

// esDo sends one request as elastic/changeme and decodes the response into
// out, if given. It returns the status.
func esDo(t *testing.T, esURL, method, path, body string, out any) int {
	t.Helper()
	req, err := http.NewRequest(method, esURL+path, bytes.NewBufferString(body))
	require.NoError(t, err)
	req.SetBasicAuth("elastic", "changeme")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	if out != nil {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(out))
	}
	return resp.StatusCode
}

func uniqueStoreName(prefix string) string {
	return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// openStore opens the store of one run: what an input sees.
func openStore(t *testing.T, s StoreSettings, name, assignment string, fence int64) (*jobStore, *statestore.Store) {
	t.Helper()
	s.Fence = fence
	js, err := openJobStore(context.Background(), logptest.NewTestingLogger(t, ""), s, name, assignment)
	require.NoError(t, err)
	st, err := js.States().StoreFor("", "")
	require.NoError(t, err)
	t.Cleanup(func() {
		st.Close()
		_ = js.Close()
	})
	return js, st
}

type cursorValue struct {
	By string `json:"by"`
	N  int    `json:"n"`
}

func getCursor(t *testing.T, st *statestore.Store, key string) (cursorValue, bool) {
	t.Helper()
	var v cursorValue
	err := st.Get(key, &v)
	if errors.Is(err, es.ErrKeyUnknown) {
		return v, false
	}
	require.NoError(t, err)
	return v, true
}

// A run loads every stored entry, not just the first page: aws-s3 keeps
// one entry per object. Set JOBRUNTIME_ES_URL (elastic/changeme).
func TestStoreLoadsEveryEntry(t *testing.T) {
	settings := storeSettings(t)

	name := "proto-store-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	const n = 2500
	open := func(assignment string) (*jobStore, *statestore.Store) {
		js, err := openJobStore(context.Background(), logptest.NewTestingLogger(t, ""), settings, name, assignment)
		require.NoError(t, err)
		st, err := js.States().StoreFor("", "")
		require.NoError(t, err)
		return js, st
	}

	js, st := open("a1")
	for i := range n {
		require.NoError(t, st.Set(fmt.Sprintf("filebeat::aws-s3::state::obj-%05d", i), map[string]any{"i": i}))
	}
	st.Close()
	require.NoError(t, js.Close())

	js, st = open("a2")
	defer js.Close()
	defer st.Close()
	seen := map[string]bool{}
	require.NoError(t, st.Each(func(k string, _ statestore.ValueDecoder) (bool, error) {
		assert.False(t, seen[k], "%s read twice", k)
		seen[k] = true
		return true, nil
	}))
	assert.Len(t, seen, n)
	assert.True(t, js.observation().found)
}
