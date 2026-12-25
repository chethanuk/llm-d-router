package requestcontrol

import (
	"testing"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/requestattributereporter"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
)

// Issue reproduction through the director, plus a stream that reports usage at the end.
func TestReporterProbe(t *testing.T) {
	for _, tt := range []struct {
		name  string
		final fwkrequest.Usage
		want  float64
	}{
		{name: "no_usage"},
		{name: "usage_on_last_chunk", final: fwkrequest.Usage{PromptTokens: 2, CompletionTokens: 6}, want: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := requestattributereporter.New(t.Context(), requestattributereporter.Config{
				Attributes: []requestattributereporter.Attribute{{
					Key:        requestattributereporter.AttributeKey{Name: "ratio"},
					Expression: "usage.completion_tokens / usage.prompt_tokens",
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p), "")
			reqCtx := newResponseBodyTestRequestContext("test")
			d.HandleResponseBody(t.Context(), reqCtx, false)
			reqCtx.Usage = tt.final
			d.HandleResponseBody(t.Context(), reqCtx, true)
			t.Logf("DynamicMetadata: %v", reqCtx.Response.DynamicMetadata)
			got := reqCtx.Response.DynamicMetadata.GetFields()["envoy.lb"].GetStructValue().GetFields()["ratio"].GetNumberValue()
			if got != tt.want {
				t.Errorf("ratio = %v, want %v", got, tt.want)
			}
		})
	}
}
