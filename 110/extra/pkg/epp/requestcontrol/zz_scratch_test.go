package requestcontrol

import (
	"bytes"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestattributereporter"
)

// Scratch only: a stream of two chunks that never carries usage.
func TestScratchReporterNoUsage(t *testing.T) {
	var buf bytes.Buffer
	ctx := log.IntoContext(t.Context(), logutil.NewTestLoggerWithWriter(&buf))
	p, err := requestattributereporter.New(ctx, requestattributereporter.Config{
		Attributes: []requestattributereporter.Attribute{{
			Key:        requestattributereporter.AttributeKey{Name: "ratio"},
			Expression: "usage.completion_tokens / usage.prompt_tokens",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p), "")
	reqCtx := newResponseBodyTestRequestContext("scratch")
	d.HandleResponseBody(ctx, reqCtx, false)
	d.HandleResponseBody(ctx, reqCtx, true)
	time.Sleep(200 * time.Millisecond)
	t.Logf("DynamicMetadata: %v", reqCtx.Response.DynamicMetadata)
	if reqCtx.Response.DynamicMetadata != nil {
		t.Errorf("metadata sent to Envoy: %v", reqCtx.Response.DynamicMetadata)
	}
}
