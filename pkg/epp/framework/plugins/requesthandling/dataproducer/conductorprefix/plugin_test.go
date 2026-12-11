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

package conductorprefix

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	tokenproducer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
	"github.com/llm-d/llm-d-router/pkg/kvcache"
)

const testInstanceLabel = "conductor.mooncake/instance-id"

type wireCounts struct {
	Device   int `msgpack:"device"`
	CPULocal int `msgpack:"cpu_local"`
	CPUShare int `msgpack:"cpu_share"`
	Disk     int `msgpack:"disk"`
}

// conductorReply builds the Conductor /query response with every key that
// Mooncake's PackCacheHitResult writes: {"instances": {instanceID: {
// "longest_matched", "dp", "rank_matches": {rank: counts}, "device",
// "cpu_local", "cpu_share", "disk"}}}. Rank keys are decimal strings.
func conductorReply(instances map[string]map[string]wireCounts) map[string]any {
	inst := map[string]any{}
	for id, ranks := range instances {
		var best wireCounts
		dp := map[string]int{}
		for rank, c := range ranks {
			dp[rank] = c.Disk
			if c.Disk > best.Disk {
				best = c
			}
		}
		inst[id] = map[string]any{
			"longest_matched": best.Disk, "dp": dp, "rank_matches": ranks,
			"device": best.Device, "cpu_local": best.CPULocal, "cpu_share": best.CPUShare, "disk": best.Disk,
		}
	}
	return map[string]any{"instances": inst}
}

func writeMsgpack(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	b, err := msgpack.Marshal(v)
	if err != nil {
		t.Errorf("marshal reply: %v", err)
		return
	}
	w.Header().Set("Content-Type", "application/msgpack")
	_, _ = w.Write(b)
}

func endpoint(name string, labels map[string]string) fwksched.Endpoint {
	return fwksched.NewEndpoint(
		&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Name: name}, Name: name, Labels: labels},
		fwkdl.NewMetrics(), fwkdl.NewAttributes())
}

// dpEndpoint is one data-parallel rank of a multi-rank pod, selected by header.
func dpEndpoint(name string, rank int, labels map[string]string) fwksched.Endpoint {
	return fwksched.NewEndpoint(
		&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Name: name}, Name: name, RankIndex: rank, RankByHeader: true, Labels: labels},
		fwkdl.NewMetrics(), fwkdl.NewAttributes())
}

// decodeTokens reads token_ids sent as a binary of little-endian int32.
func decodeTokens(t *testing.T, v any) []uint32 {
	t.Helper()
	b, ok := v.([]byte)
	if !ok || len(b)%4 != 0 {
		t.Errorf("token_ids = %T of %v, want a binary of little-endian int32", v, v)
		return nil
	}
	out := make([]uint32, len(b)/4)
	for i := range out {
		out[i] = binary.LittleEndian.Uint32(b[4*i:])
	}
	return out
}

func seqTokens(n int) []uint32 {
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(i + 1)
	}
	return out
}

func request(tokens []uint32, salt string) *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{
		TargetModel: "m",
		Body: &fwkrequest.InferenceRequestBody{
			TokenizedRequest: &fwkrequest.TokenizedRequest{
				Prompts:   []fwkrequest.PromptTokens{{TokenIDs: tokens}},
				CacheSalt: salt,
			},
		},
	}
}

func matchInfo(t *testing.T, p *dataProducer, ep fwksched.Endpoint) *attrprefix.PrefixCacheMatchInfo {
	t.Helper()
	v, ok := ep.Get(p.dk)
	require.True(t, ok, "endpoint %s must carry PrefixCacheMatchInfo", ep.GetMetadata().Name)
	info, ok := v.(*attrprefix.PrefixCacheMatchInfo)
	require.True(t, ok)
	return info
}

func assertNoAttribute(t *testing.T, p *dataProducer, endpoints []fwksched.Endpoint) {
	t.Helper()
	for _, ep := range endpoints {
		_, ok := ep.Get(p.dk)
		assert.False(t, ok, "endpoint %s must not carry PrefixCacheMatchInfo", ep.GetMetadata().Name)
	}
}

type wantMatch struct {
	matchBlocks     int
	cachedBlocks    int
	confirmedBlocks int
	gpuBlocks       int
	cpuBlocks       int
}

func assertMatch(t *testing.T, want wantMatch, info *attrprefix.PrefixCacheMatchInfo, name string) {
	t.Helper()
	assert.Equal(t, want.matchBlocks, info.MatchBlocks(), "MatchBlocks for %s", name)
	assert.Equal(t, want.cachedBlocks, info.CachedBlockCount(), "CachedBlockCount for %s", name)
	assert.Equal(t, want.confirmedBlocks, info.ConfirmedCachedBlockCount(), "ConfirmedCachedBlockCount for %s", name)
	require.True(t, info.HasTierData(), "tier data for %s", name)
	gpu, _ := info.CachedBlocksForTier(kvcache.GPUTier)
	cpu, _ := info.CachedBlocksForTier(kvcache.CPUTier)
	assert.Equal(t, want.gpuBlocks, gpu, "gpu tier blocks for %s", name)
	assert.Equal(t, want.cpuBlocks, cpu, "cpu tier blocks for %s", name)
}

func TestProduce_ScoresEndpointsFromConductor(t *testing.T) {
	tokens := seqTokens(64)

	tests := []struct {
		name               string
		configModel        string
		tenantID           string
		instanceIDLabel    string
		singleRankFallback bool
		timeoutMs          int
		salt               string
		endpoints          func() []fwksched.Endpoint
		handler            func(t *testing.T) http.HandlerFunc
		wantErr            bool
		errContains        string
		maxDuration        time.Duration
		// want is keyed by endpoint name; nil with wantErr means no attribute.
		want map[string]wantMatch
	}{
		{
			name: "device_hit_outranks_shared_pool_hit",
			salt: "s1",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost {
						t.Errorf("method = %s, want POST", r.Method)
					}
					if r.URL.Path != "/query" {
						t.Errorf("path = %s, want /query", r.URL.Path)
					}
					if ct := r.Header.Get("Content-Type"); ct != "application/msgpack" {
						t.Errorf("Content-Type = %q, want application/msgpack", ct)
					}
					var body map[string]any
					if err := msgpack.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("request body is not msgpack: %v", err)
					} else {
						assert.Equal(t, "m", body["model"])
						assert.EqualValues(t, 16, body["block_size"])
						assert.Equal(t, "s1", body["cache_salt"])
						assert.NotContains(t, body, "tenant_id", "tenant_id must be omitted when unset")
						assert.Equal(t, tokens, decodeTokens(t, body["token_ids"]))
					}
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"pod-a": {"0": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64}},
						"pod-b": {"0": {CPUShare: 64, Disk: 64}},
					}))
				}
			},
			// A full 64-token hit credits 63 tokens: the engine recomputes the last one.
			// A device prefix proves no host-resident chain, so the cpu tier stays 0.
			want: map[string]wantMatch{
				"pod-a": {matchBlocks: 3, cachedBlocks: 3, confirmedBlocks: 3, gpuBlocks: 3},
				// The shared pool scores but is not counted as held by the endpoint.
				"pod-b": {matchBlocks: 2},
			},
		},
		{
			name: "miss_scores_every_endpoint_zero",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, map[string]any{"instances": map[string]any{}})
				}
			},
			want: map[string]wantMatch{"pod-a": {}, "pod-b": {}},
		},
		{
			name: "single_rank_pod_ignores_other_dp_rank_without_fallback",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"pod-a": {"3": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32}},
					}))
				}
			},
			want: map[string]wantMatch{"pod-a": {}},
		},
		{
			name:               "single_rank_pod_matches_its_registered_global_dp_rank",
			singleRankFallback: true,
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), dpEndpoint("pod-b", 0, nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"pod-a": {"3": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32}},
						// A header-selected rank 0 must not take rank 3's hit.
						"pod-b": {"3": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32}},
					}))
				}
			},
			want: map[string]wantMatch{
				"pod-a": {matchBlocks: 2, cachedBlocks: 2, confirmedBlocks: 2, gpuBlocks: 2},
				"pod-b": {},
			},
		},
		{
			// Only port 1's engine registered: port 0 shares the instance ID,
			// so it stays on strict lookup and does not take port 1's hit.
			name:               "multi_port_pod_with_one_registered_rank_uses_strict_rank_lookup",
			instanceIDLabel:    testInstanceLabel,
			singleRankFallback: true,
			endpoints: func() []fwksched.Endpoint {
				labels := map[string]string{testInstanceLabel: "inst-1"}
				port1 := fwksched.NewEndpoint(
					&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Name: "pod-a-1"}, Name: "pod-a-1", RankIndex: 1, Labels: labels},
					fwkdl.NewMetrics(), fwkdl.NewAttributes())
				return []fwksched.Endpoint{endpoint("pod-a-0", labels), port1}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"inst-1": {"1": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32}},
					}))
				}
			},
			want: map[string]wantMatch{
				"pod-a-0": {},
				"pod-a-1": {matchBlocks: 2, cachedBlocks: 2, confirmedBlocks: 2, gpuBlocks: 2},
			},
		},
		{
			name: "disk_hit_is_weighted_below_host_memory_hit",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						// Capped to 63 tokens: cpu_local 0.8*63/16 = 3 blocks, disk 0.4*63/16 = 1.
						"pod-a": {"0": {CPULocal: 64, CPUShare: 64, Disk: 64}},
						"pod-b": {"0": {Disk: 64}},
					}))
				}
			},
			want: map[string]wantMatch{
				"pod-a": {matchBlocks: 3, cachedBlocks: 3, confirmedBlocks: 3, cpuBlocks: 3},
				"pod-b": {matchBlocks: 1},
			},
		},
		{
			name: "oversized_reply_fails_without_scoring",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						strings.Repeat("x", 9<<20): {"0": {Device: 64}},
					}))
				}
			},
			wantErr:     true,
			errContains: "response exceeds",
		},
		{
			name:               "single_rank_pods_sharing_an_instance_id_are_not_scored",
			instanceIDLabel:    testInstanceLabel,
			singleRankFallback: true,
			endpoints: func() []fwksched.Endpoint {
				labels := map[string]string{testInstanceLabel: "dp-group"}
				return []fwksched.Endpoint{endpoint("pod-a", labels), endpoint("pod-b", labels)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"dp-group": {
							"0": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32},
							"1": {Disk: 32},
						},
					}))
				}
			},
			want: map[string]wantMatch{"pod-a": {}, "pod-b": {}},
		},
		{
			name:            "label_instance_id_and_dp_rank_select_counts",
			instanceIDLabel: testInstanceLabel,
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{
					dpEndpoint("pod-x", 1, map[string]string{testInstanceLabel: "inst-x"}),
					dpEndpoint("pod-y", 1, map[string]string{testInstanceLabel: "inst-y"}),
				}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"inst-x": {
							"0": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64},
							"1": {Device: 32, CPULocal: 32, CPUShare: 32, Disk: 32},
						},
						// Rank 0 only: pod-y serves rank 1, so it has no match.
						"inst-y": {"0": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64}},
						// Pod name must be ignored when a label is configured.
						"pod-x": {"1": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64}},
					}))
				}
			},
			want: map[string]wantMatch{
				"pod-x": {matchBlocks: 2, cachedBlocks: 2, confirmedBlocks: 2, gpuBlocks: 2},
				"pod-y": {},
			},
		},
		{
			name: "inconsistent_counts_are_capped_at_a_full_match",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						// More tokens than the prompt has.
						"pod-a": {"0": {Device: 1000, CPULocal: 1000, CPUShare: 1000, Disk: 1000}},
						// Negative and non-cumulative tiers.
						"pod-b": {"0": {Device: -16, CPULocal: 32, CPUShare: 0, Disk: 16}},
					}))
				}
			},
			want: map[string]wantMatch{
				"pod-a": {matchBlocks: 3, cachedBlocks: 3, confirmedBlocks: 3, gpuBlocks: 3},
				"pod-b": {matchBlocks: 1, cachedBlocks: 2, confirmedBlocks: 2, cpuBlocks: 2},
			},
		},
		{
			name:        "target_model_and_tenant_are_sent_when_configured_model_is_empty",
			configModel: "-",
			tenantID:    "t1",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					var body map[string]any
					if err := msgpack.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("request body is not msgpack: %v", err)
					}
					assert.Equal(t, "m", body["model"], "model falls back to the request's target model")
					assert.Equal(t, "t1", body["tenant_id"])
					assert.NotContains(t, body, "cache_salt", "cache_salt must be omitted when unset")
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"pod-a": {"0": {CPULocal: 32, CPUShare: 32, Disk: 32}},
					}))
				}
			},
			want: map[string]wantMatch{"pod-a": {matchBlocks: 1, cachedBlocks: 2, confirmedBlocks: 2, cpuBlocks: 2}},
		},
		{
			name: "conductor_error_status_fails_without_scoring",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(_ *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "context not found", http.StatusServiceUnavailable)
				}
			},
			wantErr:     true,
			errContains: "context not found",
		},
		{
			name:      "slow_conductor_times_out_without_scoring",
			timeoutMs: 20,
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-time.After(300 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
					writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
						"pod-a": {"0": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64}},
					}))
				}
			},
			wantErr:     true,
			maxDuration: 250 * time.Millisecond,
		},
		{
			name: "wrong_schema_reply_fails_without_scoring",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil)}
			},
			handler: func(t *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					writeMsgpack(t, w, map[string]any{"instances": "pod-a"})
				}
			},
			wantErr: true,
		},
		{
			name: "malformed_reply_fails_without_scoring",
			endpoints: func() []fwksched.Endpoint {
				return []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			},
			handler: func(_ *testing.T) http.HandlerFunc {
				return func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("{not msgpack"))
				}
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler(t))
			defer srv.Close()

			timeoutMs := tc.timeoutMs
			if timeoutMs == 0 {
				timeoutMs = 1000
			}
			model := "m"
			if tc.configModel == "-" {
				model = ""
			}
			p, err := newDataProducer(context.Background(), "conductor", config{
				URL: srv.URL + "/", BlockSizeTokens: 16, Model: model, TenantID: tc.tenantID,
				InstanceIDLabel: tc.instanceIDLabel, TimeoutMs: timeoutMs, SingleRankFallback: tc.singleRankFallback,
			})
			require.NoError(t, err)

			endpoints := tc.endpoints()
			start := time.Now()
			err = p.Produce(context.Background(), request(tokens, tc.salt), endpoints)
			elapsed := time.Since(start)

			if tc.wantErr {
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.errContains)
				assertNoAttribute(t, p, endpoints)
				if tc.maxDuration > 0 {
					assert.Less(t, elapsed, tc.maxDuration, "Produce must honor timeoutMs")
				}
				return
			}
			require.NoError(t, err)
			for _, ep := range endpoints {
				name := ep.GetMetadata().Name
				info := matchInfo(t, p, ep)
				assertMatch(t, tc.want[name], info, name)
				assert.Equal(t, 4, info.TotalBlocks(), "TotalBlocks for %s", name)
				assert.Equal(t, 16, info.BlockSizeTokens(), "BlockSizeTokens for %s", name)
			}
		})
	}
}

func TestProduce_SkipsUnscorableRequests(t *testing.T) {
	tests := []struct {
		name        string
		configModel string
		req         *fwksched.InferenceRequest
	}{
		{
			name: "request_without_tokenized_prompt",
			req:  &fwksched.InferenceRequest{TargetModel: "target-model", Body: &fwkrequest.InferenceRequestBody{}},
		},
		{
			name: "request_with_two_prompts",
			req: &fwksched.InferenceRequest{
				TargetModel: "target-model",
				Body: &fwkrequest.InferenceRequestBody{
					TokenizedRequest: &fwkrequest.TokenizedRequest{Prompts: []fwkrequest.PromptTokens{
						{TokenIDs: seqTokens(32)}, {TokenIDs: seqTokens(32)},
					}},
				},
			},
		},
		{
			name: "prompt_shorter_than_one_block",
			req:  request(seqTokens(15), ""),
		},
		{
			name: "multimodal_prompt",
			req: &fwksched.InferenceRequest{
				TargetModel: "m",
				Body: &fwkrequest.InferenceRequestBody{
					TokenizedRequest: &fwkrequest.TokenizedRequest{Prompts: []fwkrequest.PromptTokens{{
						TokenIDs:           seqTokens(64),
						MultiModalFeatures: []fwkrequest.MultiModalFeature{{Hash: "img", Offset: 4, Length: 8}},
					}}},
				},
			},
		},
		{
			// Without lora_name, a base-model hit would be a false hit for the adapter.
			name: "lora_adapter_target",
			req: func() *fwksched.InferenceRequest {
				r := request(seqTokens(64), "")
				r.TargetModel = "adapter"
				return r
			}(),
		},
		{
			// Conductor rejects an empty model.
			name:        "no_configured_or_target_model",
			configModel: "-",
			req: func() *fwksched.InferenceRequest {
				r := request(seqTokens(64), "")
				r.TargetModel = ""
				return r
			}(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				t.Errorf("Conductor must not be queried for an unscorable request")
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer srv.Close()

			model := "m"
			if tc.configModel == "-" {
				model = ""
			}
			p, err := newDataProducer(context.Background(), "conductor", config{URL: srv.URL, BlockSizeTokens: 16, Model: model, TimeoutMs: 1000})
			require.NoError(t, err)

			endpoints := []fwksched.Endpoint{endpoint("pod-a", nil), endpoint("pod-b", nil)}
			require.NoError(t, p.Produce(context.Background(), tc.req, endpoints))
			assertNoAttribute(t, p, endpoints)
		})
	}
}

func TestNewDataProducer_RejectsInvalidConfig(t *testing.T) {
	valid := config{URL: "http://conductor:13333", BlockSizeTokens: 16, TimeoutMs: 100}

	tests := []struct {
		name   string
		mutate func(*config)
	}{
		{name: "missing_url", mutate: func(c *config) { c.URL = "" }},
		{name: "url_without_scheme", mutate: func(c *config) { c.URL = "conductor:13333" }},
		{name: "url_without_host", mutate: func(c *config) { c.URL = "http://" }},
		{name: "url_with_user_info", mutate: func(c *config) { c.URL = "http://user:secret@conductor:13333" }},
		{name: "url_with_path", mutate: func(c *config) { c.URL = "http://conductor:13333/query" }},
		{name: "url_with_query", mutate: func(c *config) { c.URL = "http://conductor:13333?x=1" }},
		{name: "zero_block_size", mutate: func(c *config) { c.BlockSizeTokens = 0 }},
		{name: "zero_timeout", mutate: func(c *config) { c.TimeoutMs = 0 }},
		{name: "timeout_above_maximum", mutate: func(c *config) { c.TimeoutMs = 1001 }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			_, err := newDataProducer(context.Background(), "conductor", cfg)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret", "errors must not echo credentials")
		})
	}

	_, err := newDataProducer(context.Background(), "conductor", valid)
	assert.NoError(t, err, "baseline config must be accepted")
}

func TestFactory_BuildsProducerFromJSONConfig(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := msgpack.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("request body is not msgpack: %v", err)
		}
		assert.Equal(t, "m", body["model"])
		assert.Equal(t, "t1", body["tenant_id"])
		writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
			// Global dp_rank 2 reaches the rank-0 endpoint through singleRankFallback.
			"inst-a": {"2": {Device: 64, CPULocal: 64, CPUShare: 64, Disk: 64}},
		}))
	}))
	defer srv.Close()

	raw := fmt.Sprintf(`{"url": %q, "blockSizeTokens": 16, "model": "m", "tenantID": "t1", "instanceIDLabel": %q, "timeoutMs": 250, "singleRankFallback": true}`, srv.URL, testInstanceLabel)
	h := plugin.NewEppHandle(context.Background(), nil)
	got, err := Factory("conductor", plugin.StrictDecoder(json.RawMessage(raw)), h)
	require.NoError(t, err)
	p, ok := got.(*dataProducer)
	require.True(t, ok)
	assert.Equal(t, PluginType, p.TypedName().Type)
	assert.Equal(t, 300*time.Millisecond, p.ProduceTimeout(), "timeoutMs plus the director margin")

	endpoints := []fwksched.Endpoint{endpoint("pod-a", map[string]string{testInstanceLabel: "inst-a"})}
	require.NoError(t, p.Produce(context.Background(), request(seqTokens(64), ""), endpoints))
	assert.Equal(t, 3, matchInfo(t, p, endpoints[0]).MatchBlocks())
}

func TestFactory_DefaultsTimeout(t *testing.T) {
	raw := `{"url": "http://conductor:13333", "blockSizeTokens": 16}`
	got, err := Factory("conductor", plugin.StrictDecoder(json.RawMessage(raw)), plugin.NewEppHandle(context.Background(), nil))
	require.NoError(t, err)
	assert.Equal(t, time.Duration(defaultTimeoutMs)*time.Millisecond+produceTimeoutMargin, got.(*dataProducer).ProduceTimeout())
}

func TestProduce_CreditsAtMostPromptLengthMinusOne(t *testing.T) {
	tests := []struct {
		name      string
		tokens    int
		wantMatch int
		wantTotal int
	}{
		{name: "one_full_block_prompt_credits_nothing", tokens: 16, wantMatch: 0, wantTotal: 1},
		{name: "one_block_plus_one_token_credits_the_block", tokens: 17, wantMatch: 1, wantTotal: 1},
		{name: "partial_tail_block_is_not_counted", tokens: 70, wantMatch: 4, wantTotal: 4},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				// Conductor reports every queried token as cached.
				n := tc.tokens
				writeMsgpack(t, w, conductorReply(map[string]map[string]wireCounts{
					"pod-a": {"0": {Device: n, CPULocal: n, CPUShare: n, Disk: n}},
				}))
			}))
			defer srv.Close()

			p, err := newDataProducer(context.Background(), "conductor", config{URL: srv.URL, BlockSizeTokens: 16, Model: "m", TimeoutMs: 1000})
			require.NoError(t, err)
			endpoints := []fwksched.Endpoint{endpoint("pod-a", nil)}
			require.NoError(t, p.Produce(context.Background(), request(seqTokens(tc.tokens), ""), endpoints))

			info := matchInfo(t, p, endpoints[0])
			assert.Equal(t, tc.wantMatch, info.MatchBlocks())
			assert.Equal(t, tc.wantMatch, info.CachedBlockCount())
			assert.Equal(t, tc.wantTotal, info.TotalBlocks())
		})
	}
}

func TestConsumes_RequiresExactTokenIDs(t *testing.T) {
	p, err := newDataProducer(context.Background(), "conductor", config{URL: "http://conductor:13333", BlockSizeTokens: 16, TimeoutMs: 100})
	require.NoError(t, err)
	dep, ok := p.Consumes().Required[tokenproducer.TokenizedPromptDataKey].(plugin.ConsumedData)
	require.True(t, ok, "the tokenized request dependency carries a producer matcher")

	tests := []struct {
		name    string
		attrs   map[string]string
		wantErr bool
	}{
		{name: "vllm_exact_tokens", attrs: map[string]string{tokenproducer.AttrBackend: tokenproducer.BackendVLLM, tokenproducer.AttrExactTokens: tokenproducer.ExactTokensTrue}},
		{name: "passthrough_exact_tokens", attrs: map[string]string{tokenproducer.AttrBackend: tokenproducer.BackendPassthrough, tokenproducer.AttrExactTokens: tokenproducer.ExactTokensTrue}},
		{name: "estimate_pseudo_tokens", attrs: map[string]string{tokenproducer.AttrBackend: tokenproducer.BackendEstimate, tokenproducer.AttrExactTokens: tokenproducer.ExactTokensFalse}, wantErr: true},
		{name: "exact_tokens_unreported", attrs: map[string]string{tokenproducer.AttrBackend: tokenproducer.BackendVLLM}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := dep.Matches(tc.attrs)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
