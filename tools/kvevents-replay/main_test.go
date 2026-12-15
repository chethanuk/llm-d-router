/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvcache/metrics"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
)

// writeRecording records payloads as one pod's vLLM wire events, the way the
// EPP does when eventRecordingPath is set. The recording pool is never
// started, so its events reach the file but not an index.
func writeRecording(t *testing.T, path string, payloads ...[]byte) {
	t.Helper()
	idx, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
	require.NoError(t, err)
	tp, err := kvblock.NewChunkedTokenDatabase(kvblock.DefaultTokenProcessorConfig())
	require.NoError(t, err)
	adapter, err := engineadapter.NewAdapter(engineadapter.EngineTypeVLLM)
	require.NoError(t, err)
	cfg := kvevents.DefaultConfig()
	cfg.EventRecordingPath = path
	pool, err := kvevents.NewPool(cfg, idx, tp, adapter)
	require.NoError(t, err)
	for i, payload := range payloads {
		pool.AddTask(&kvevents.RawMessage{Topic: "kv@10.0.0.1:8000@model", Sequence: uint64(i), Payload: payload})
	}
	pool.Shutdown(context.Background())
}

func vllmBatch(t *testing.T, event any) []byte {
	t.Helper()
	payload, err := msgpack.Marshal([]any{1.0, []any{event}, nil})
	require.NoError(t, err)
	return payload
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestRunReplaysRecordingIntoIndex(t *testing.T) {
	tokens := make([]uint32, 32)
	for i := range tokens {
		tokens[i] = uint32(i + 1)
	}
	recording := filepath.Join(t.TempDir(), "events.rec")
	writeRecording(t, recording,
		vllmBatch(t, map[string]any{
			"type":         "BlockStored",
			"block_hashes": []uint64{101, 102},
			"token_ids":    tokens,
			"block_size":   16,
			"medium":       "GPU",
		}),
		vllmBatch(t, []any{"NotAnEvent"}),
	)
	// The precise-prefix-cache-producer parameters, as the EPP config holds
	// them. The recording path of the capture session is not written to.
	config := writeFile(t, "config.json", `{
		"indexerConfig": {"kvBlockIndexConfig": {"enableMetrics": true}},
		"kvEventsConfig": {"concurrency": 2, "discoverPods": false,
			"eventRecordingPath": "`+filepath.Join(t.TempDir(), "absent-dir", "capture.rec")+`"}
	}`)
	// The counters are process-wide, so expect the run's increments.
	admissions := testutil.ToFloat64(metrics.Admissions) + 2
	unknownTags := testutil.ToFloat64(metrics.KVEventUnknownTagsSkipped.WithLabelValues("NotAnEvent")) + 1

	var out bytes.Buffer
	require.NoError(t, run([]string{"--config", config, recording}, &out))

	assert.Contains(t, out.String(), fmt.Sprintf("llm_d_epp_kv_cache_index_admissions_total %g\n", admissions))
	assert.Contains(t, out.String(),
		fmt.Sprintf("llm_d_epp_kv_cache_events_unknown_tags_skipped_total{tag=%q} %g\n", "NotAnEvent", unknownTags))
	assert.Contains(t, out.String(), "wall_time ")
}

func TestRunRejectsBadInput(t *testing.T) {
	recording := filepath.Join(t.TempDir(), "events.rec")
	writeRecording(t, recording)
	config := writeFile(t, "config.json", `{}`)

	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "no_arguments", args: nil, wantErr: "usage:"},
		{name: "no_config", args: []string{recording}, wantErr: "usage:"},
		{name: "no_recording", args: []string{"--config", config}, wantErr: "usage:"},
		{name: "two_recordings", args: []string{"--config", config, recording, recording}, wantErr: "usage:"},
		{name: "missing_config", args: []string{"--config", filepath.Join(t.TempDir(), "absent.json"), recording}, wantErr: "absent.json"},
		{name: "unknown_config_field", args: []string{"--config", writeFile(t, "bad.json", `{"bogus": 1}`), recording}, wantErr: "bogus"},
		{name: "missing_recording", args: []string{"--config", config, filepath.Join(t.TempDir(), "absent.rec")}, wantErr: "absent.rec"},
		{name: "source_ref_config", args: []string{"--config", writeFile(t, "ref.json", `{"kvEventsSourceRef": "kv-events-source"}`), recording}, wantErr: "kvEventsSourceRef"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, run(tt.args, &bytes.Buffer{}), tt.wantErr)
		})
	}
}

func TestRunAcceptsNullKVEventsConfig(t *testing.T) {
	recording := filepath.Join(t.TempDir(), "events.rec")
	writeRecording(t, recording)
	config := writeFile(t, "config.json", `{"kvEventsConfig": null}`)

	require.NoError(t, run([]string{"--config", config, recording}, &bytes.Buffer{}))
}
