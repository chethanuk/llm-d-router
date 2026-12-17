package handlers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol/parsing"
	eppmetrics "github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

// n=4 samples of 11 tokens each: wall time 1s TTFT + 10s decode.
func TestReproTPOTWithParallelSamples(t *testing.T) {
	eppmetrics.Register()
	eppmetrics.Reset()
	t.Cleanup(eppmetrics.Reset)
	server := NewStreamingServer(nil, &mockDirector{}, parsing.NewParserRegistry([]fwkrh.Parser{openai.NewOpenAIParser()}, logr.Discard()), 0)
	t0 := time.Now().Add(-time.Minute)
	reqCtx := &RequestContext{
		IncomingModelName: "model", TargetModelName: "model", apiSurface: reqcommon.APITypeChatCompletions.Surface(),
		RequestReceivedTimestamp: t0, FirstTokenTimestamp: t0.Add(time.Second), ModelServerStreaming: true,
		Request:  &Request{Headers: map[string]string{":path": reqcommon.APITypeChatCompletions.Path()}},
		Response: &Response{Headers: map[string]string{reqcommon.HeaderContentType: reqcommon.MediaTypeEventStream}},
	}
	ctx := logutil.NewTestLoggerIntoContext(context.Background())
	for i := 0; i < 4; i++ {
		server.HandleResponseBody(ctx, reqCtx, []byte(fmt.Sprintf(`data: {"choices":[{"index":%d,"delta":{"content":"x"}}]}`+"\n\n", i)), false)
	}
	reqCtx.ResponseCompleteTimestamp = t0.Add(11 * time.Second)
	server.HandleResponseBody(ctx, reqCtx, []byte(`data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":44}}`+"\n\ndata: [DONE]\n\n"), true)
	labels := map[string]string{"api_surface": reqcommon.APITypeChatCompletions.String()}
	tpot := findHistogramMetric(t, "llm_d_epp_request_streaming_tpot_seconds", labels).GetSampleSum()
	ntpot := findHistogramMetric(t, "llm_d_epp_request_ntpot_seconds", labels).GetSampleSum()
	t.Logf("per-sample truth: TPOT=1.000s NTPOT=1.000s; EPP observed: TPOT=%.4fs NTPOT=%.4fs (completion_tokens=%d)", tpot, ntpot, reqCtx.Usage.CompletionTokens)
	if tpot < 0.9 {
		t.Errorf("TPOT %.4fs understates per-sample TPOT 1.0s by %.1fx", tpot, 1/tpot)
	}
}
