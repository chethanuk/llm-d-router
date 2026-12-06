package passthrough

import (
	"context"
	"testing"
)

func TestPassthroughParseResponseUsage(t *testing.T) {
	p := NewPassthroughParser()
	for _, tt := range []struct {
		name, ct, body           string
		wantCompletion, wantEvts int
		wantNil                  bool
	}{
		{"json_usage", "application/json", `{"usage":{"prompt_tokens":3,"completion_tokens":7}}`, 7, 0, false},
		{"sse_events_no_usage", "text/event-stream", "data: {\"a\":1}\n\ndata: {\"a\":2}\n\ndata: [DONE]\n\n", 0, 2, false},
		{"grpc_opaque", "application/grpc", "\x00\x00\x00\x00\x01x", 0, 0, true},
		{"json_invalid", "application/json", `not json`, 0, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := p.ParseResponse(context.Background(), []byte(tt.body), map[string]string{"content-type": tt.ct}, true)
			if err != nil {
				t.Fatal(err)
			}
			if tt.wantNil {
				if got != nil {
					t.Fatalf("got %+v, want nil", got)
				}
				return
			}
			c := 0
			if got.Usage != nil {
				c = got.Usage.CompletionTokens
			}
			if c != tt.wantCompletion || got.StreamedEvents != tt.wantEvts {
				t.Fatalf("completion=%d events=%d, want %d %d", c, got.StreamedEvents, tt.wantCompletion, tt.wantEvts)
			}
		})
	}
}
