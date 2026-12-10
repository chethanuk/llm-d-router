package inflightload

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/common/grpc/grpcframe"
	"github.com/llm-d/llm-d-router/pkg/common/grpc/vllm/gen/vllmpb"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/vllmhttp"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/vllminference"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/bylabel"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
)

// The session id vLLM echoes on KV store events depends on the endpoint:
//   - vllm.Inference gRPC reads only GenerateRequest.session_id
//     (rust/src/server/src/grpc/convert.rs:89) and no x-session-id metadata.
//   - HTTP /inference/v1/generate reads only the x-session-id header
//     (entrypoints/scale_out/token_in_token_out/serving.py:456); a body
//     session_id is ignored (GenerateRequest uses pydantic's default extra=ignore).
//
// sessionStamp applies the chat/completions precedence (body, header, vllm_xargs)
// to both, so the stamp it waits for is never the one the engine reports.
func TestKVEventPrefillCompletion_GenerateSessionIDMatchesEngine(t *testing.T) {
	t.Parallel()
	prompt := seq(0, 200)
	session := "client-session"

	grpcFramed, err := grpcframe.MarshalProto(&vllmpb.GenerateRequest{
		Model:     "m",
		Prompt:    &vllmpb.GenerateRequest_TokenIds{TokenIds: &vllmpb.TokenIds{Ids: prompt}},
		SessionId: &session,
	})
	require.NoError(t, err)

	cases := []struct {
		name string
		// engineStamp returns the session id the engine tags store events with.
		payload     func(t *testing.T) fwkrequest.RequestPayload
		engineStamp func(req string, headers map[string]string) string
	}{
		{
			name: "vllm.Inference gRPC with session_id field",
			payload: func(t *testing.T) fwkrequest.RequestPayload {
				parsed, err := vllminference.NewVllmInferenceParser().ParseRequest(context.Background(), grpcFramed,
					map[string]string{":path": vllmpb.Inference_Generate_FullMethodName})
				require.NoError(t, err)
				return parsed.Body.Payload
			},
			engineStamp: func(string, map[string]string) string { return session },
		},
		{
			name: "HTTP generate with body session_id",
			payload: func(t *testing.T) fwkrequest.RequestPayload {
				parsed, err := vllmhttp.NewVllmHTTPParser().ParseRequest(context.Background(),
					[]byte(`{"model":"m","token_ids":[1,2,3],"sampling_params":{"max_tokens":4},"session_id":"client-session"}`),
					map[string]string{":path": "/inference/v1/generate"})
				require.NoError(t, err)
				return parsed.Body.Payload
			},
			// Header only; vLLM ignores the body field.
			engineStamp: func(_ string, headers map[string]string) string { return headers[sessionIDHeader] },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			producer := newKVEventsProducer(t, "kv-gen-session-"+tc.name)
			ctx := context.Background()
			prefill := newEventEndpoint("prefill-0", bylabel.RolePrefill, prefillAddress)
			decode := newEventEndpoint("decode-0", bylabel.RoleDecode, decodeAddress)
			prefillID := fullEndpointName("prefill-0")

			req := newStampedRequest("req-g", prompt)
			req.Body.Payload = tc.payload(t)
			require.NoError(t, producer.PreRequest(ctx, req, pdResult(prefill, decode)))
			require.Equal(t, int64(1), producer.requestTracker.get(prefillID))

			stamp := tc.engineStamp(req.RequestID, req.Headers)
			require.NotEmpty(t, stamp, "the engine must receive a session id the producer can match")
			source := kvevents.EventSource{Endpoint: decodeSource}
			require.NoError(t, producer.ProcessEvents(ctx, source, storeBatch(stamp, prompt[128:192])))
			require.Equal(t, int64(0), producer.requestTracker.get(prefillID),
				"the store event tagged with the id the engine received must complete the prefill footprint")
		})
	}
}
