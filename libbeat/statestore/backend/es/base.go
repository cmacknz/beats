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

package es

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/elastic/beats/v7/libbeat/common/transform/typeconv"
	"github.com/elastic/beats/v7/libbeat/esleg/eslegclient"
	"github.com/elastic/beats/v7/libbeat/statestore/backend"
	"github.com/elastic/beats/v7/pkg/logp"
)

type baseStore struct {
	ctx   context.Context
	cli   *eslegclient.Connection
	name  string
	index string
	log   *logp.Logger
}

const docType = "_doc"

func renderIndexName(name string) string {
	return "agentless-state-" + name
}

func NewStore(ctx context.Context, log *logp.Logger, cli *eslegclient.Connection, name string) *baseStore {
	return &baseStore{
		cli:   cli,
		name:  name,
		index: renderIndexName(name),
		log:   log,
		ctx:   ctx,
	}
}

func (b *baseStore) Get(key string, to any) error {
	if b == nil {
		return nil
	}

	return b.get(key, to)
}

func (b *baseStore) get(key string, to any) error {
	status, data, err := b.cli.Request("GET", fmt.Sprintf("/%s/%s/%s", b.index, docType, url.QueryEscape(key)), "", nil, nil)

	if err != nil {
		if status == http.StatusNotFound {
			return ErrKeyUnknown
		}
		return err
	}

	var qr queryResult
	err = json.Unmarshal(data, &qr)
	if err != nil {
		return err
	}

	err = json.Unmarshal(qr.Source.Value, to)
	if err != nil {
		return err
	}
	return nil
}

func (b *baseStore) Has(key string) (bool, error) {
	// Do nothing for now if the store was not initialized
	if b == nil {
		return false, nil
	}

	var v any
	err := b.get(key, &v)
	if err != nil {
		if errors.Is(err, ErrKeyUnknown) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// eachPageSize is how many entries Each reads per request.
const eachPageSize = 1000

func (b *baseStore) Each(fn func(string, backend.ValueDecoder) (bool, error)) error {
	// Do nothing for now if the store was not initialized
	if b == nil {
		return nil
	}

	// Each reads with _search, which only sees refreshed documents. A
	// cursor written by the previous holder of the input a moment ago would
	// be missed, and the input would start over. Refresh the index first.
	// It is named exactly, so it is refreshed even though the agentless
	// template makes it hidden (a wildcard refresh would skip it).
	if status, _, err := b.cli.Request("POST", "/"+b.index+"/_refresh", "", nil, nil); err != nil && status != http.StatusNotFound {
		return fmt.Errorf("refresh %s: %w", b.index, err)
	}

	// Inputs such as aws-s3 keep one entry per object, so there can be many
	// more than one page. Read every page from one point in time, so each
	// key is seen exactly once even while entries are written.
	status, data, err := b.cli.Request("POST", "/"+b.index+"/_pit", "", map[string]string{"keep_alive": "1m"}, nil)
	if err != nil {
		if status == http.StatusNotFound {
			return nil
		}
		return fmt.Errorf("open point in time on %s: %w", b.index, err)
	}
	var pit struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(data, &pit); err != nil {
		return fmt.Errorf("open point in time on %s: %w", b.index, err)
	}
	defer func() {
		_, _, _ = b.cli.Request("DELETE", "/_pit", "", nil, map[string]any{"id": pit.ID})
	}()

	var after []any
	for {
		body := map[string]any{
			"size":  eachPageSize,
			"query": map[string]any{"match_all": map[string]any{}},
			"pit":   map[string]any{"id": pit.ID, "keep_alive": "1m"},
			"sort":  []any{map[string]any{"_shard_doc": "asc"}},
		}
		if after != nil {
			body["search_after"] = after
		}
		_, data, err := b.cli.Request("POST", "/_search", "", nil, body)
		if err != nil {
			return fmt.Errorf("read %s: %w", b.index, err)
		}
		var page struct {
			PitID string `json:"pit_id"`
			Hits  struct {
				Hits []struct {
					searchResult
					Sort []any `json:"sort"`
				} `json:"hits"`
			} `json:"hits"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return err
		}
		if page.PitID != "" {
			pit.ID = page.PitID
		}

		for _, hit := range page.Hits.Hits {
			var e entry
			if err := json.Unmarshal(hit.Source.Value, &e.value); err != nil {
				return err
			}
			key, err := url.QueryUnescape(hit.ID)
			if err != nil {
				return err
			}
			cont, err := fn(key, e)
			if !cont || err != nil {
				return err
			}
		}

		if len(page.Hits.Hits) < eachPageSize {
			return nil
		}
		after = page.Hits.Hits[len(page.Hits.Hits)-1].Sort
	}
}

func (b *baseStore) Set(key string, value any) error {
	if b == nil {
		return nil
	}

	doc := renderRequest(value)
	_, _, err := b.cli.Request("PUT", fmt.Sprintf("/%s/%s/%s", b.index, docType, url.QueryEscape(key)), "", nil, doc)
	if err != nil {
		return err
	}
	return nil
}

func (b *baseStore) Remove(key string) error {
	if b == nil {
		return nil
	}

	_, _, err := b.cli.Delete(b.index, docType, url.QueryEscape(key), nil)
	if err != nil {
		return err
	}
	return nil
}

func (b *baseStore) Close() error {
	return nil
}

type queryResult struct {
	Found  bool `json:"found"`
	Source struct {
		Value json.RawMessage `json:"v"`
	} `json:"_source"`
}

type doc struct {
	Value     any `struct:"v"`
	UpdatedAt any `struct:"updated_at"`
}

type entry struct {
	value any
}

func (e entry) Decode(to any) error {
	return typeconv.Convert(to, e.value)
}

func renderRequest(val any) doc {
	return doc{
		Value:     val,
		UpdatedAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
}

type searchResult struct {
	ID     string `json:"_id"`
	Source struct {
		Value json.RawMessage `json:"v"`
	} `json:"_source"`
}
