package openai

import (
	"context"
	"testing"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
)

func TestZZExtraKey(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/chat/completions": `{"model":"m","messages":[{"role":"user","content":"hi"}],"cache_salt":"s"`,
		"/v1/completions":      `{"model":"m","prompt":"hi","cache_salt":"s"`,
	} {
		t.Run(path, func(t *testing.T) {
			salt := func(b string) string {
				r, err := NewOpenAIParser().ParseRequest(context.Background(), []byte(b), map[string]string{":path": path})
				if err != nil {
					t.Fatal(err)
				}
				return tokenizer.CacheSaltFromBody(r.Body)
			}
			with, without := salt(body+`,"extra_key":"a"}`), salt(body+`}`)
			if with == without {
				t.Errorf("same salt %q with and without extra_key", with)
			}
		})
	}
}
