package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/fairness/weightedfairshare"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/passthrough"
)

type r2Director struct {
	mockDirector
	resp fwkrh.Response
}

func (d *r2Director) HandleResponseBody(_ context.Context, reqCtx *RequestContext, eos bool) *RequestContext {
	if eos { // what requestcontrol/director.go builds
		d.resp = fwkrh.Response{EndOfStream: true, Usage: reqCtx.Usage, StreamedEvents: reqCtx.StreamedEvents}
	}
	return reqCtx
}

const r2Body = `{"id":"x","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":400,"total_tokens":500}}`

// responseFor drives the real ext_proc server with the default-like parser set and returns the Response the policy sees.
func responseFor(t *testing.T, path string) fwkrh.Response {
	srv := &replayProcessServer{ctx: context.Background(), reqs: []*extProcPb.ProcessingRequest{
		newRequestHeaders(map[string]string{":path": path}),
		{Request: &extProcPb.ProcessingRequest_RequestBody{RequestBody: &extProcPb.HttpBody{
			Body: []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`), EndOfStream: true}}},
		{Request: &extProcPb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extProcPb.HttpHeaders{
			Headers: &configPb.HeaderMap{Headers: []*configPb.HeaderValue{{Key: reqcommon.HeaderContentType, RawValue: []byte("application/json")}}}}}},
		{Request: &extProcPb.ProcessingRequest_ResponseBody{ResponseBody: &extProcPb.HttpBody{Body: []byte(r2Body), EndOfStream: true}}},
	}}
	d := &r2Director{}
	reg := NewParserRegistry([]fwkrh.Parser{openai.NewOpenAIParser(), passthrough.NewPassthroughParser()}, logr.Discard())
	require.NoError(t, NewStreamingServer(nil, d, reg, 0).Process(srv))
	return d.resp
}

func r2Queue(id string, now time.Time) flowcontrol.FlowQueueAccessor {
	key := flowcontrol.FlowKey{ID: id}
	return &fwkfcmocks.MockFlowQueueAccessor{LenV: 1, FlowKeyV: key, PeekV: &fwkfcmocks.MockQueueItemAccessor{EnqueueTimeV: now,
		OriginalRequestV: &fwkfcmocks.MockFlowControlRequest{FlowKeyV: key, InferenceRequestV: &fwksched.InferenceRequest{FairnessID: id}}}}
}

func TestR2PassthroughCharged(t *testing.T) {
	for _, tc := range []struct{ name, pathA, params string }{
		{"control", reqcommon.PathChatCompletions, ""},
		{"batch default", "/v1/chat/completions/batch", ""},
		{"invocations default", "/invocations", ""},
		{"batch costPerRequest=500", "/v1/chat/completions/batch", `{"costPerRequest":500}`},
		{"batch costPerRequest=1", "/v1/chat/completions/batch", `{"costPerRequest":1}`},
		{"batch 1/0/0", "/v1/chat/completions/batch", `{"costPerRequest":1,"costPerInputToken":0,"costPerOutputToken":0}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			respA, respB := responseFor(t, tc.pathA), responseFor(t, reqcommon.PathChatCompletions)
			t.Logf("A(%s) Usage=%+v Events=%d | B Usage=%+v", tc.pathA, respA.Usage, respA.StreamedEvents, respB.Usage)
			var dec *json.Decoder
			if tc.params != "" {
				dec = json.NewDecoder(bytes.NewReader([]byte(tc.params)))
			}
			pl, err := weightedfairshare.WeightedFairShareFairnessPolicyFactory("p", dec, nil)
			require.NoError(t, err)
			p := pl.(interface {
				flowcontrol.FairnessPolicy
				NewState(context.Context) any
				ResponseBody(context.Context, *fwksched.InferenceRequest, *fwkrh.Response, *fwkdl.EndpointMetadata)
			})
			now := time.Now()
			qs := []flowcontrol.FlowQueueAccessor{r2Queue("A", now), r2Queue("B", now)}
			b := &fwkfcmocks.MockPriorityBandAccessor{PolicyStateV: p.NewState(context.Background()),
				IterateQueuesFunc: func(cb func(flowcontrol.FlowQueueAccessor) bool) {
					for _, q := range qs {
						if !cb(q) {
							return
						}
					}
				}}
			picks := map[string]int{}
			for range 50 {
				q, err := p.Pick(context.Background(), b)
				require.NoError(t, err)
				id := q.FlowKey().ID
				picks[id]++
				r := respB
				if id == "A" {
					r = respA
				}
				p.ResponseBody(context.Background(), &fwksched.InferenceRequest{FairnessID: id}, &r, nil)
			}
			t.Logf("picks over 50: A=%d B=%d", picks["A"], picks["B"])
		})
	}
}
