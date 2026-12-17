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
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/vllmhttp"
	eppmetrics "github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol/parsing"
)

// Multi-choice streams can report aggregate usage without per-choice
// timing. Their token totals and NTPOT remain request-wide, and EPP skips TPOT
// for a recognized n > 1 on Chat Completions, Completions and vLLM Generate.
func TestProcessStreamingTPOTSkipsParallelSamples(t *testing.T) {
	const ttft, decode = 100 * time.Millisecond, 200 * time.Millisecond
	for _, tc := range []struct {
		name, path, nField string
		samples, perSample int
		wantTPOT           bool
	}{
		{name: "chat_without_n", path: reqcommon.PathChatCompletions, samples: 1, perSample: 11, wantTPOT: true},
		{name: "chat_n_1", path: reqcommon.PathChatCompletions, nField: `"n":1,`, samples: 1, perSample: 11, wantTPOT: true},
		{name: "chat_n_4", path: reqcommon.PathChatCompletions, nField: `"n":4,`, samples: 4, perSample: 11},
		{name: "completions_n_2", path: reqcommon.PathCompletions, nField: `"n":2,`, samples: 2, perSample: 21},
		// Responses has no n, so the backend returns one output and TPOT stays.
		{name: "responses_stray_n", path: reqcommon.PathResponses, nField: `"n":4,`, samples: 1, perSample: 11, wantTPOT: true},
		{name: "provider_responses_stray_n", path: "/provider/responses", nField: `"n":4,`, samples: 1, perSample: 11, wantTPOT: true},
		// vLLM Generate reads n from sampling_params, not from the top level.
		{name: "vllm_generate_n_2", path: reqcommon.PathVLLMGenerate, nField: `"sampling_params":{"n":2},`, samples: 2, perSample: 21},
		{name: "vllm_generate_stray_top_level_n", path: reqcommon.PathVLLMGenerate, nField: `"n":4,"sampling_params":{"n":1},`, samples: 1, perSample: 11, wantTPOT: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The fake clock of the bubble makes every latency exact.
			synctest.Test(t, func(t *testing.T) {
				eppmetrics.Register()
				eppmetrics.Reset()
				t.Cleanup(eppmetrics.Reset)
				ctx, cancel := context.WithCancel(logutil.NewTestLoggerIntoContext(context.Background()))
				defer cancel()

				body := `{"model":"m",` + tc.nField + `"stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`
				chunk := `{"choices":[{"index":%d,"delta":{"content":"x"}}]}`
				usage := "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":%d}}\n\ndata: [DONE]\n\n"
				switch api, _ := reqcommon.MatchAPIType(tc.path); api {
				case reqcommon.APITypeVLLMGenerate:
					body = `{"model":"m",` + tc.nField + `"stream":true,"token_ids":[1]}`
				case reqcommon.APITypeCompletions:
					body = `{"model":"m",` + tc.nField + `"stream":true,"stream_options":{"include_usage":true},"prompt":"hi"}`
					chunk = `{"choices":[{"index":%d,"text":"x"}]}`
				case reqcommon.APITypeResponses:
					body = `{"model":"m",` + tc.nField + `"stream":true,"input":"hi"}`
					chunk = `{"type":"response.output_text.delta","output_index":%d,"delta":"x"}`
					usage = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":%d}}}\n\n"
				}
				var first strings.Builder
				for i := 0; i < tc.samples; i++ {
					fmt.Fprintf(&first, "data: "+chunk+"\n\n", i)
				}
				total := tc.samples * tc.perSample
				last := fmt.Sprintf(usage, total)

				registry := parsing.NewParserRegistry([]fwkrh.Parser{openai.NewOpenAIParser(), vllmhttp.NewVllmHTTPParser()}, logr.Discard())
				srv := newPacedProcessServer(ctx)
				done := make(chan error, 1)
				go func() {
					done <- NewStreamingServer(nil, &mockDirector{stream: true}, registry, 0).Process(srv)
				}()
				srv.feed(t, newRequestHeaders(map[string]string{":path": tc.path}))
				srv.feed(t, requestBodyMsg([]byte(body)))
				srv.next(t, "the request header response")
				srv.next(t, "the request body response")
				time.Sleep(ttft)
				srv.feed(t, responseHeadersMsg("text/event-stream", false))
				srv.next(t, "the response header response")
				srv.feed(t, responseBodyMsg([]byte(first.String()), false))
				srv.next(t, "the first token response")
				time.Sleep(decode)
				srv.feed(t, responseBodyMsg([]byte(last), true))
				srv.next(t, "the final response")
				close(srv.in)
				require.NoError(t, wait(t, done))

				labels := map[string]string{"api_surface": reqcommon.DetectAPISurface(tc.path).String()}
				tokens := findHistogramMetric(t, "llm_d_epp_request_output_tokens", labels)
				require.Equal(t, uint64(1), tokens.GetSampleCount())
				require.InDelta(t, float64(total), tokens.GetSampleSum(), 0, "token totals keep every sample")
				ntpot := findHistogramMetric(t, "llm_d_epp_request_ntpot_seconds", labels)
				require.Equal(t, uint64(1), ntpot.GetSampleCount())
				require.InDelta(t, (ttft+decode).Seconds()/float64(total), ntpot.GetSampleSum(), 1e-12, "NTPOT stays end-to-end time over all tokens")
				if !tc.wantTPOT {
					// Empty labels match any series, so TPOT has no observation under any label.
					require.Zero(t, histogramSampleCount(t, "llm_d_epp_request_streaming_tpot_seconds", map[string]string{}), "no TPOT for %d choices", tc.samples)
					return
				}
				tpot := findHistogramMetric(t, "llm_d_epp_request_streaming_tpot_seconds", labels)
				require.Equal(t, uint64(1), tpot.GetSampleCount())
				require.InDelta(t, decode.Seconds()/float64(total-1), tpot.GetSampleSum(), 1e-12)
			})
		})
	}
}
