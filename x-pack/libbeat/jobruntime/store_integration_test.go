// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/elastic/beats/v7/libbeat/statestore"
	"github.com/elastic/beats/v7/pkg/logp/logptest"
)

// A run loads every stored entry, not just the first page: aws-s3 keeps
// one entry per object. Set JOBRUNTIME_ES_URL (elastic/changeme).
func TestStoreLoadsEveryEntry(t *testing.T) {
	esURL := os.Getenv("JOBRUNTIME_ES_URL")
	if esURL == "" {
		t.Skip("JOBRUNTIME_ES_URL not set")
	}
	req, _ := http.NewRequest(http.MethodPost, esURL+"/_security/api_key", bytes.NewBufferString(`{"name":"jobruntime-store-test"}`))
	req.SetBasicAuth("elastic", "changeme")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	var key struct {
		ID     string `json:"id"`
		APIKey string `json:"api_key"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&key))
	settings := StoreSettings{URL: esURL, APIKey: key.ID + ":" + key.APIKey}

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
