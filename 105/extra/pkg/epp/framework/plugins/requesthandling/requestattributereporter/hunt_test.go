package requestattributereporter

import (
	"context"
	"testing"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func TestHuntZeroDenominator(t *testing.T) {
	for _, e := range []string{"double(usage.completion_tokens) / double(usage.prompt_tokens)", "1.0 / double(usage.prompt_tokens)"} {
		p, err := New(context.Background(), Config{Attributes: []Attribute{{Key: AttributeKey{Name: "x"}, Expression: e}}})
		if err != nil {
			t.Fatal(err)
		}
		r := &fwkrh.Response{EndOfStream: true}
		p.ResponseBody(context.Background(), &scheduling.InferenceRequest{}, r, &datalayer.EndpointMetadata{})
		if r.DynamicMetadata != nil {
			t.Errorf("%s: reported %v", e, r.DynamicMetadata)
		}
	}
}
