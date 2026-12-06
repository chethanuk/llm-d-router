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

package handlers

import (
	"context"
	"testing"
	"time"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/fairness/weightedfairshare"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/anthropic"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/passthrough"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/systemone"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/vllmhttp"
)

// endCapturingDirector keeps the RequestContext the director sees at end of stream.
type endCapturingDirector struct {
	mockDirector
	end *RequestContext
}

func (d *endCapturingDirector) HandleResponseBody(_ context.Context, reqCtx *RequestContext, endOfStream bool) *RequestContext {
	if endOfStream {
		d.end = reqCtx
	}
	return reqCtx
}

const chargedRespBody = `{"id":"x","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":100,"total_tokens":110}}`

// responseFor runs one request/response on path through the real server and the
// default parser set, and returns the Response the director would build (director.go:1021-1028).
func responseFor(t *testing.T, path string) *fwkrh.Response {
	t.Helper()
	srv := &replayProcessServer{
		ctx: context.Background(),
		reqs: []*extProcPb.ProcessingRequest{
			newRequestHeaders(map[string]string{":path": path}),
			{Request: &extProcPb.ProcessingRequest_RequestBody{RequestBody: &extProcPb.HttpBody{
				Body:        []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
				EndOfStream: true,
			}}},
			{Request: &extProcPb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extProcPb.HttpHeaders{
				Headers: &configPb.HeaderMap{Headers: []*configPb.HeaderValue{
					{Key: "content-type", RawValue: []byte("application/json")},
				}},
			}}},
			{Request: &extProcPb.ProcessingRequest_ResponseBody{ResponseBody: &extProcPb.HttpBody{
				Body: []byte(chargedRespBody), EndOfStream: true,
			}}},
		},
	}
	director := &endCapturingDirector{}
	// Same order as config/loader/defaults.go ensureParsers.
	registry := NewParserRegistry([]fwkrh.Parser{
		openai.NewOpenAIParser(), anthropic.NewAnthropicParser(), vllmhttp.NewVllmHTTPParser(),
		systemone.NewSystemOneParser(), passthrough.NewPassthroughParser(),
	}, logr.Discard())
	require.NoError(t, NewStreamingServer(nil, director, registry, 0).Process(srv))
	require.NotNil(t, director.end, "director never saw end of stream")
	return &fwkrh.Response{EndOfStream: true, Usage: director.end.Usage, StreamedEvents: director.end.StreamedEvents}
}

type fairnessPolicy interface {
	NewState(context.Context) any
	Pick(context.Context, flowcontrol.PriorityBandAccessor) (flowcontrol.FlowQueueAccessor, error)
	ResponseBody(context.Context, *fwksched.InferenceRequest, *fwkrh.Response, *fwkdl.EndpointMetadata)
}

func backlogged(id string, enq time.Time) flowcontrol.FlowQueueAccessor {
	key := flowcontrol.FlowKey{ID: id}
	return &fwkfcmocks.MockFlowQueueAccessor{LenV: 1, FlowKeyV: key, PeekV: &fwkfcmocks.MockQueueItemAccessor{
		EnqueueTimeV:     enq,
		OriginalRequestV: &fwkfcmocks.MockFlowControlRequest{FlowKeyV: key, InferenceRequestV: &fwksched.InferenceRequest{FairnessID: id}},
	}}
}

func TestPassthroughResponseIsCharged(t *testing.T) {
	for _, tt := range []struct{ name, pathA string }{
		{"unclaimed path /v1/chat/completions/batch", "/v1/chat/completions/batch"},
		{"control /v1/chat/completions", "/v1/chat/completions"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			respA, respB := responseFor(t, tt.pathA), responseFor(t, "/v1/chat/completions")
			t.Logf("A on %s: Usage={prompt:%d completion:%d} StreamedEvents=%d",
				tt.pathA, respA.Usage.PromptTokens, respA.Usage.CompletionTokens, respA.StreamedEvents)

			plugin, err := weightedfairshare.WeightedFairShareFairnessPolicyFactory("wfs", nil, nil)
			require.NoError(t, err)
			p := plugin.(fairnessPolicy)
			now := time.Now()
			qs := []flowcontrol.FlowQueueAccessor{backlogged("A", now), backlogged("B", now)}
			band := &fwkfcmocks.MockPriorityBandAccessor{
				PolicyStateV: p.NewState(context.Background()),
				IterateQueuesFunc: func(cb func(flowcontrol.FlowQueueAccessor) bool) {
					for _, q := range qs {
						if !cb(q) {
							return
						}
					}
				},
			}
			picks := map[string]int{}
			for range 50 {
				q, err := p.Pick(context.Background(), band)
				require.NoError(t, err)
				id := q.FlowKey().ID
				picks[id]++
				resp := respB
				if id == "A" {
					resp = respA
				}
				p.ResponseBody(context.Background(), &fwksched.InferenceRequest{FairnessID: id}, resp, nil)
			}
			t.Logf("picks over 50 rounds: A=%d B=%d (expected A=25 B=25)", picks["A"], picks["B"])
			require.InDelta(t, 25, picks["A"], 1)
			require.InDelta(t, 25, picks["B"], 1)
		})
	}
}
