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

package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/common/routing"
	"github.com/llm-d/llm-d-router/pkg/sidecar/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// TestRequestInput pins requestInput's own contract: extractMMItems returns an
// empty slice on the error path too, so a caller-level test cannot tell a
// malformed input from an absent one.
func TestRequestInput(t *testing.T) {
	tests := []struct {
		name      string
		input     any
		absent    bool
		wantItems int
		wantErr   bool
	}{
		{
			name:   "absent input",
			absent: true,
		},
		{
			name:      "input array",
			input:     json.RawMessage(`[{"role":"user"},{"role":"user"}]`),
			wantItems: 2,
		},
		{
			name:  "bare string is a single text turn",
			input: json.RawMessage(`"hello"`),
		},
		{
			name:  "explicit null is treated as absent",
			input: json.RawMessage(`null`),
		},
		{
			name:    "object",
			input:   json.RawMessage(`{"role":"user"}`),
			wantErr: true,
		},
		{
			name:    "number",
			input:   json.RawMessage(`42`),
			wantErr: true,
		},
		{
			name:    "bool",
			input:   json.RawMessage(`true`),
			wantErr: true,
		},
		// requestMessages accepts an already-decoded slice; requestInput
		// refuses one, because nothing writes a decoded slice under input.
		{
			name:    "decoded slice of raw messages",
			input:   []json.RawMessage{json.RawMessage(`{"role":"user"}`)},
			wantErr: true,
		},
		{
			name:    "fully decoded array",
			input:   []any{map[string]any{"role": "user"}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := map[string]any{}
			if !tt.absent {
				request[reqcommon.FieldInput] = tt.input
			}

			items, err := requestInput(request)

			if tt.wantErr {
				assert.Error(t, err)
				assert.Nil(t, items)
				return
			}
			assert.NoError(t, err)
			assert.Len(t, items, tt.wantItems)
		})
	}
}

func TestECPipelineTokenLimits(t *testing.T) {
	tests := []struct {
		name    string
		apiType reqcommon.APIType
		path    string
		body    string
		// Output cap fields the prefill request must set to 1.
		tokenFields []string
	}{
		{
			name:        "chat",
			apiType:     reqcommon.APITypeChatCompletions,
			path:        reqcommon.PathChatCompletions,
			body:        `{"model":"m","messages":[{"role":"user","content":"hello"}],"max_tokens":80,"max_completion_tokens":90,"min_tokens":5}`,
			tokenFields: []string{reqcommon.FieldMaxTokens, reqcommon.FieldMaxCompletionTokens},
		},
		{
			name:        "responses",
			apiType:     reqcommon.APITypeResponses,
			path:        reqcommon.PathResponses,
			body:        `{"model":"m","input":"hello","max_output_tokens":800,"store":true}`,
			tokenFields: []string{reqcommon.FieldMaxOutputTokens},
		},
		{
			name:        "responses without limit",
			apiType:     reqcommon.APITypeResponses,
			path:        reqcommon.PathResponses,
			body:        `{"model":"m","input":"hello"}`,
			tokenFields: []string{reqcommon.FieldMaxOutputTokens},
		},
		{
			name:        "generate",
			apiType:     reqcommon.APITypeVLLMGenerate,
			path:        reqcommon.PathVLLMGenerate,
			body:        `{"model":"m","token_ids":[1,2],"sampling_params":{"max_tokens":800,"min_tokens":5,"temperature":0.7}}`,
			tokenFields: []string{reqcommon.FieldMaxTokens},
		},
		{
			name:        "generate without limits",
			apiType:     reqcommon.APITypeVLLMGenerate,
			path:        reqcommon.PathVLLMGenerate,
			body:        `{"model":"m","token_ids":[1,2],"sampling_params":{"temperature":0.7}}`,
			tokenFields: []string{reqcommon.FieldMaxTokens},
		},
		{
			name:        "generate without sampling params",
			apiType:     reqcommon.APITypeVLLMGenerate,
			path:        reqcommon.PathVLLMGenerate,
			body:        `{"model":"m","token_ids":[1,2]}`,
			tokenFields: []string{reqcommon.FieldMaxTokens},
		},
		{
			name:        "generate with null sampling params",
			apiType:     reqcommon.APITypeVLLMGenerate,
			path:        reqcommon.PathVLLMGenerate,
			body:        `{"model":"m","token_ids":[1,2],"sampling_params":null}`,
			tokenFields: []string{reqcommon.FieldMaxTokens},
		},
		{
			name:        "generate with non-object sampling params",
			apiType:     reqcommon.APITypeVLLMGenerate,
			path:        reqcommon.PathVLLMGenerate,
			body:        `{"model":"m","token_ids":[1,2],"sampling_params":"not-an-object"}`,
			tokenFields: []string{reqcommon.FieldMaxTokens},
		},
	}

	for _, connector := range []string{constants.ECExampleConnector, constants.ECConnectorNIXL, constants.ECConnectorMooncake} {
		t.Run(connector, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					prefillBodies := make(chan map[string]any, 1)
					prefill := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						assert.Equal(t, tt.path, r.URL.Path)
						var body map[string]any
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
						prefillBodies <- body
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"kv_transfer_params":{}}`))
					}))
					defer prefill.Close()

					decodeURL, err := url.Parse("http://decoder:8000")
					require.NoError(t, err)
					srv := NewProxy(Config{Port: "0", DecoderURL: decodeURL, KVConnector: constants.KVConnectorNIXLV2, ECConnector: connector})
					srv.logger = log.Log
					srv.allowlistValidator = &AllowlistValidator{}
					var decodeBody map[string]any
					srv.decoderProxy = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						assert.Equal(t, tt.path, r.URL.Path)
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&decodeBody))
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{}`))
					})

					// Text-only inputs exercise the EC handoff without requiring multimodal API support.
					req := httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
					req.Header.Set(routing.PrefillEndpointHeader, strings.TrimPrefix(prefill.URL, "http://"))
					req.Header.Set(routing.EncoderEndpointsHeader, "encoder:8000")
					recorder := httptest.NewRecorder()
					srv.disaggregatedPrefillHandler(tt.apiType)(recorder, req)
					require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
					require.Len(t, prefillBodies, 1)
					prefillBody := <-prefillBodies
					require.NotNil(t, decodeBody)

					var wantPrefill, wantDecode map[string]any
					require.NoError(t, json.Unmarshal([]byte(tt.body), &wantPrefill))
					require.NoError(t, json.Unmarshal([]byte(tt.body), &wantDecode))
					limits := wantPrefill
					if tt.apiType == reqcommon.APITypeVLLMGenerate {
						limits, _ = wantPrefill[reqcommon.FieldSamplingParams].(map[string]any)
						if limits == nil {
							limits = make(map[string]any)
							wantPrefill[reqcommon.FieldSamplingParams] = limits
						}
					}
					for _, field := range tt.tokenFields {
						limits[field] = float64(1)
					}
					// The prefill request drops min_tokens; see reqcommon.CapSingleToken.
					delete(limits, reqcommon.FieldMinTokens)
					wantPrefill[reqcommon.FieldStream] = false
					wantPrefill[reqcommon.FieldCacheHitThreshold] = float64(0)
					if tt.apiType == reqcommon.APITypeResponses {
						// The synthetic prefill leg pins store so it leaves no
						// stored response object behind. The responses case sends
						// store: true, so the wantDecode compare below pins that
						// the decode leg forwards the client's own value.
						wantPrefill[reqcommon.FieldStore] = false
					}
					delete(prefillBody, reqcommon.FieldKVTransferParams)
					assert.Equal(t, wantPrefill, prefillBody)

					delete(decodeBody, reqcommon.FieldKVTransferParams)
					delete(decodeBody, reqcommon.FieldCacheHitThreshold)
					assert.Equal(t, wantDecode, decodeBody)
				})
			}
		})
	}
}

func TestECPipelineResponsesImage(t *testing.T) {
	for _, connector := range []string{constants.ECExampleConnector, constants.ECConnectorNIXL} {
		t.Run(connector, func(t *testing.T) {
			var encoderCalls atomic.Int32
			encoder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				encoderCalls.Add(1)
				var body map[string]any
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))

				// The encoder is addressed with the client's own API, so a
				// Responses request's input_image part arrives unmodified
				// under input, not reshaped into chat completions' messages.
				assert.Equal(t, reqcommon.PathResponses, r.URL.Path)
				input, ok := body["input"].([]any)
				require.True(t, ok, "encoder request must carry input")
				require.Len(t, input, 1)
				msg, ok := input[0].(map[string]any)
				require.True(t, ok)
				content, ok := msg["content"].([]any)
				require.True(t, ok)
				require.Len(t, content, 1)
				part, ok := content[0].(map[string]any)
				require.True(t, ok)
				assert.Equal(t, "input_image", part["type"])
				assert.Equal(t, "https://example.com/image.jpg", part["image_url"])

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"choices":[{"message":{"content":""}}],"ec_transfer_params":{"hash-0":{"peer_host":"10.0.0.1"}}}`))
			}))
			defer encoder.Close()

			var prefillECParams any
			prefill := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				prefillECParams = body[reqcommon.FieldECTransferParams]
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"kv_transfer_params":{}}`))
			}))
			defer prefill.Close()

			decodeURL, err := url.Parse("http://decoder:8000")
			require.NoError(t, err)
			srv := NewProxy(Config{Port: "0", DecoderURL: decodeURL, KVConnector: constants.KVConnectorNIXLV2, ECConnector: connector})
			srv.logger = log.Log
			srv.allowlistValidator = &AllowlistValidator{}
			var decodeCalls atomic.Int32
			srv.decoderProxy = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				decodeCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
			})

			body := `{"model":"m","input":[{"role":"user","content":[{"type":"input_text","text":"what is this?"},{"type":"input_image","image_url":"https://example.com/image.jpg"}]}]}`
			req := httptest.NewRequest(http.MethodPost, reqcommon.PathResponses, strings.NewReader(body))
			req.Header.Set(routing.PrefillEndpointHeader, strings.TrimPrefix(prefill.URL, "http://"))
			req.Header.Set(routing.EncoderEndpointsHeader, strings.TrimPrefix(encoder.URL, "http://"))
			recorder := httptest.NewRecorder()
			srv.disaggregatedPrefillHandler(reqcommon.APITypeResponses)(recorder, req)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			assert.Equal(t, int32(1), encoderCalls.Load(), "the encoder must be called for a Responses request carrying an image")
			assert.Equal(t, int32(1), decodeCalls.Load(), "the pipeline must still reach the decoder after the encoder/prefill stages")

			// Merging the encoder's params into the prefill body is what the
			// ec-nixl connector exists to do: without this the pipeline can
			// reach every stage in order and still prime nothing the prefiller
			// can look up. ec-example primes by status alone and merges nothing.
			if connector == constants.ECConnectorNIXL {
				assert.Equal(t,
					map[string]any{"hash-0": map[string]any{"peer_host": "10.0.0.1"}},
					prefillECParams,
					"the encoder's ec_transfer_params must reach the prefiller")
			} else {
				assert.Nil(t, prefillECParams, "ec-example must not synthesize ec_transfer_params")
			}
		})
	}
}

// TestECPipelineGenerateFeatures pins the encoder fan-out for vLLM's token-in
// /inference/v1/generate API, where multimodal data rides in a top-level
// features object instead of chat content parts. Each features entry with a
// kwargs_data slot and a usable span becomes one encoder request, in
// placeholder order, carrying the first token plus that span's tokens with the
// placeholder rebased to 1. Features vLLM would reject send no encoder request,
// and the prefiller always gets the client's features, token_ids and cache_salt as sent.
func TestECPipelineGenerateFeatures(t *testing.T) {
	type enc struct {
		hash string
		body map[string]any
	}
	encBody := func(hash, mod string, tokenIDs []any, placeholder map[string]any, kw string) enc {
		return enc{hash: hash, body: map[string]any{
			"model":     "m",
			"token_ids": tokenIDs,
			"features": map[string]any{
				"mm_hashes":       map[string]any{mod: []any{hash}},
				"mm_placeholders": map[string]any{mod: []any{placeholder}},
				"kwargs_data":     map[string]any{mod: []any{kw}},
			},
			"sampling_params": map[string]any{"max_tokens": float64(1)},
			"stream":          false,
		}}
	}
	ph := func(length float64) map[string]any { return map[string]any{"offset": float64(1), "length": length} }
	ids := func(v ...float64) []any {
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = x
		}
		return out
	}
	const head = `{"model":"m","cache_salt":"s","sampling_params":{"max_tokens":50,"min_tokens":2,"temperature":0.5},`

	tests := []struct {
		name string
		body string
		want []enc // in encoder request index order
	}{
		{
			name: "two_images",
			body: head + `"token_ids":[1,10,11,12,2,20,21,3],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":5,"length":2}]},"kwargs_data":{"image":["k0","k1"]}}}`,
			want: []enc{
				encBody("h0", "image", ids(1, 10, 11, 12), ph(3), "k0"),
				encBody("h1", "image", ids(1, 20, 21), ph(2), "k1"),
			},
		},
		{
			name: "image_and_audio_ordered_by_offset_with_is_embed",
			body: head + `"token_ids":[1,30,31,2,40,41,3],` +
				`"features":{"mm_hashes":{"image":["img"],"audio":["aud"]},"mm_placeholders":{"image":[{"offset":4,"length":2}],"audio":[{"offset":1,"length":2,"is_embed":[true,false]}]},"kwargs_data":{"image":["ki"],"audio":["ka"]}}}`,
			want: []enc{
				encBody("aud", "audio", ids(1, 30, 31), map[string]any{"offset": float64(1), "length": float64(2), "is_embed": []any{true, false}}, "ka"),
				encBody("img", "image", ids(1, 40, 41), ph(2), "ki"),
			},
		},
		{
			name: "matching_mm_metadata_is_accepted",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]},"mm_metadata":{"image":[null]}}}`,
			want: []enc{encBody("h0", "image", ids(1, 10, 11, 12), ph(3), "k0")},
		},
		{
			name: "null_kwargs_slot_is_skipped",
			body: head + `"token_ids":[1,10,11,12,2,20,21,3],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":5,"length":2}]},"kwargs_data":{"image":[null,"k1"]}}}`,
			want: []enc{encBody("h1", "image", ids(1, 20, 21), ph(2), "k1")},
		},
		{
			name: "span_past_token_ids",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":4,"length":3}]},"kwargs_data":{"image":["k0","k1"]}}}`,
		},
		{
			name: "span_past_token_ids_on_a_null_kwargs_slot",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":4,"length":3}]},"kwargs_data":{"image":["k0",null]}}}`,
		},
		{
			name: "zero_length_span",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":4,"length":0}]},"kwargs_data":{"image":["k0","k1"]}}}`,
		},
		{
			name: "is_embed_of_the_wrong_length",
			body: head + `"token_ids":[1,10,11,12,2,20,21,3],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3,"is_embed":[true]},{"offset":5,"length":2}]},"kwargs_data":{"image":["k0","k1"]}}}`,
		},
		{
			name: "is_embed_of_the_wrong_length_on_a_null_kwargs_slot",
			body: head + `"token_ids":[1,10,11,12,2,20,21,3],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3,"is_embed":[true]},{"offset":5,"length":2}]},"kwargs_data":{"image":[null,"k1"]}}}`,
		},
		{
			name: "span_overlapping_a_null_kwargs_slot",
			body: head + `"token_ids":[1,10,11,12,2,20,21,3],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3},{"offset":3,"length":2}]},"kwargs_data":{"image":[null,"k1"]}}}`,
		},
		{
			name: "mm_metadata_naming_different_modalities",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]},"mm_metadata":{"audio":["m0"]}}}`,
		},
		{
			name: "mm_metadata_of_the_wrong_length",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]},"mm_metadata":{"image":["m0","m1"]}}}`,
		},
		{
			name: "missing_offset",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"length":3}]},"kwargs_data":{"image":["k0"]}}}`,
		},
		{
			name: "null_hash",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":[null]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]}}}`,
		},
		{
			name: "null_is_embed_element",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3,"is_embed":[true,null,false]}]},"kwargs_data":{"image":["k0"]}}}`,
		},
		{
			name: "overlapping_spans_across_modalities",
			body: head + `"token_ids":[1,30,31,2,40,41,3],` +
				`"features":{"mm_hashes":{"image":["img"],"audio":["aud"]},"mm_placeholders":{"image":[{"offset":2,"length":2}],"audio":[{"offset":1,"length":2}]},"kwargs_data":{"image":["ki"],"audio":["ka"]}}}`,
		},
		{
			name: "non_string_kwargs_slot",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":[{"k":0}]}}}`,
		},
		{
			name: "lists_of_different_lengths",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0","h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0","k1"]}}}`,
		},
		{
			name: "maps_naming_different_modalities",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"],"audio":["k1"]}}}`,
		},
		{
			name: "kwargs_data_absent",
			body: head + `"token_ids":[1,10,11,12,2],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]}}}`,
		},
		{
			name: "token_ids_absent",
			body: head + `"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]}}}`,
		},
		{
			name: "token_ids_empty",
			body: head + `"token_ids":[],` +
				`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]}}}`,
		},
		{
			name: "features_not_an_object",
			body: head + `"token_ids":[1,2,3],"features":"x"}`,
		},
		{
			name: "features_null",
			body: head + `"token_ids":[1,2,3],"features":null}`,
		},
		{
			name: "no_features",
			body: head + `"token_ids":[1,2,3]}`,
		},
		{
			name: "content_parts_only_is_not_fanned_out",
			body: head + `"token_ids":[1,2,3],"content_parts":[{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}`,
		},
	}

	for _, connector := range []string{constants.ECExampleConnector, constants.ECConnectorNIXL, constants.ECConnectorMooncake} {
		t.Run(connector, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					var mu sync.Mutex
					got := map[int]map[string]any{} // keyed by the -enc-<idx> request ID suffix
					encoder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						assert.Equal(t, reqcommon.PathVLLMGenerate, r.URL.Path)
						rid := r.Header.Get(reqcommon.RequestIDHeaderKey)
						cut := strings.LastIndex(rid, "-enc-")
						if !assert.GreaterOrEqual(t, cut, 0, "encoder request ID %q", rid) {
							return
						}
						idx, err := strconv.Atoi(rid[cut+len("-enc-"):])
						assert.NoError(t, err, "encoder request ID %q", rid)
						var body map[string]any
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
						hash := ""
						if f, ok := body["features"].(map[string]any); ok {
							if hashes, ok := f["mm_hashes"].(map[string]any); ok {
								for _, v := range hashes {
									if l, ok := v.([]any); ok && len(l) == 1 {
										hash, _ = l[0].(string)
									}
								}
							}
						}
						mu.Lock()
						got[idx] = body
						mu.Unlock()
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"ec_transfer_params":{"` + hash + `":{"peer_host":"10.0.0.1"}}}`))
					}))
					defer encoder.Close()

					var prefillCalls atomic.Int32
					var prefillBody map[string]any
					prefill := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						prefillCalls.Add(1)
						assert.Equal(t, reqcommon.PathVLLMGenerate, r.URL.Path)
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&prefillBody))
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"kv_transfer_params":{}}`))
					}))
					defer prefill.Close()

					decodeURL, err := url.Parse("http://decoder:8000")
					require.NoError(t, err)
					srv := NewProxy(Config{Port: "0", DecoderURL: decodeURL, KVConnector: constants.KVConnectorNIXLV2, ECConnector: connector})
					srv.logger = log.Log
					srv.allowlistValidator = &AllowlistValidator{}
					var decodeCalls atomic.Int32
					srv.decoderProxy = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						decodeCalls.Add(1)
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{}`))
					})

					req := httptest.NewRequest(http.MethodPost, reqcommon.PathVLLMGenerate, strings.NewReader(tt.body))
					req.Header.Set(reqcommon.RequestIDHeaderKey, "rid")
					req.Header.Set(routing.PrefillEndpointHeader, strings.TrimPrefix(prefill.URL, "http://"))
					req.Header.Set(routing.EncoderEndpointsHeader, strings.TrimPrefix(encoder.URL, "http://"))
					recorder := httptest.NewRecorder()
					srv.disaggregatedPrefillHandler(reqcommon.APITypeVLLMGenerate)(recorder, req)

					require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
					assert.Equal(t, int32(1), prefillCalls.Load(), "the pipeline must reach prefill exactly once")
					assert.Equal(t, int32(1), decodeCalls.Load(), "the pipeline must reach the decoder exactly once")

					mu.Lock()
					defer mu.Unlock()
					require.Len(t, got, len(tt.want), "one encoder request per usable features entry")
					for i, w := range tt.want {
						b, ok := got[i]
						require.True(t, ok, "encoder request %d missing", i)
						if connector == constants.ECConnectorMooncake {
							assert.Contains(t, b, reqcommon.FieldECTransferParams, "ec-mooncake names the push consumer")
							delete(b, reqcommon.FieldECTransferParams)
						}
						assert.Equal(t, w.body, b, "encoder request %d (%s)", i, w.hash)
					}

					var client map[string]any
					require.NoError(t, json.Unmarshal([]byte(tt.body), &client))
					assert.Equal(t, client["features"], prefillBody["features"], "prefill must get the client's features")
					assert.Equal(t, client["token_ids"], prefillBody["token_ids"], "prefill must get the client's token_ids")
					assert.Equal(t, client["cache_salt"], prefillBody["cache_salt"], "prefill must get the client's cache_salt")

					params, _ := prefillBody[reqcommon.FieldECTransferParams].(map[string]any)
					if connector == constants.ECExampleConnector || len(tt.want) == 0 {
						assert.Nil(t, params, "no ec_transfer_params without encoder transfer metadata")
						return
					}
					for _, w := range tt.want {
						assert.Equal(t, map[string]any{"peer_host": "10.0.0.1"}, params[w.hash], "encoder %s ec_transfer_params must reach the prefiller", w.hash)
					}
					if connector == constants.ECConnectorMooncake {
						items, _ := params["ec_items"].([]any)
						assert.Len(t, items, len(tt.want), "ec-mooncake lists one ec_items entry per encoded item")
					}
				})
			}
		})
	}
}

// TestHandleEC_EncoderErrorStatus pins what a failed fanout answers the client
// and that it dispatches nothing. The encoder's status is not relayed: the
// client addressed the gateway, and which of the encoders behind it refused the
// priming leg is not a distinction the client can act on.
func TestHandleEC_EncoderErrorStatus(t *testing.T) {
	handlers := map[string]func(*Server, http.ResponseWriter, *http.Request, string, []string, p2pRouting, reqcommon.APIType){
		"ec-nixl":           (*Server).handleECNIXL,
		"ec-shared-storage": (*Server).handleECSharedStorage,
		"ec-mooncake":       (*Server).handleECMooncake,
	}
	tests := []struct {
		name        string
		encoderCode int
		wantClient  int
		truncated   bool
	}{
		{"encoder rejects the body", http.StatusBadRequest, http.StatusBadGateway, false},
		{"encoder finds the body unprocessable", http.StatusUnprocessableEntity, http.StatusBadGateway, false},
		{"encoder does not serve the route", http.StatusNotFound, http.StatusBadGateway, false},
		{"encoder is at capacity", http.StatusTooManyRequests, http.StatusBadGateway, false},
		{"encoder is unavailable", http.StatusServiceUnavailable, http.StatusBadGateway, false},
		{"encoder fails internally", http.StatusInternalServerError, http.StatusBadGateway, false},
		{"encoder response is truncated", http.StatusOK, http.StatusBadGateway, true},
	}
	chatBody, err := json.Marshal(userMessageRequest(imageURLItem("https://example.com/img.jpg")))
	require.NoError(t, err)
	apis := []struct {
		name    string
		path    string
		apiType reqcommon.APIType
		body    []byte
	}{
		{"chat_completions", reqcommon.PathChatCompletions, reqcommon.APITypeChatCompletions, chatBody},
		{"generate_features", reqcommon.PathVLLMGenerate, reqcommon.APITypeVLLMGenerate, []byte(`{"model":"m","token_ids":[1,10,11,12,2],` +
			`"features":{"mm_hashes":{"image":["h0"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["k0"]}}}`)},
	}

	for _, api := range apis {
		t.Run(api.name, func(t *testing.T) {
			for name, handle := range handlers {
				for _, tt := range tests {
					t.Run(name+"/"+tt.name, func(t *testing.T) {
						encoder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
							w.Header().Set("Content-Type", "application/json")
							if tt.truncated {
								w.Header().Set("Content-Length", "100")
							}
							w.WriteHeader(tt.encoderCode)
							_, _ = w.Write([]byte(`{"error":"nope"}`))
						}))
						defer encoder.Close()

						encoderURL, err := url.Parse(encoder.URL)
						require.NoError(t, err)
						srv := NewProxy(Config{Port: "0", DecoderURL: encoderURL})
						srv.logger = log.Log

						var dispatched bool
						srv.handlePDConnector = func(http.ResponseWriter, *http.Request, string, p2pRouting, reqcommon.APIType) {
							dispatched = true
						}
						srv.decoderProxy = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
							dispatched = true
						})

						req := httptest.NewRequest(http.MethodPost, api.path, bytes.NewReader(api.body))
						req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, &http.Server{}))
						rw := httptest.NewRecorder()

						handle(srv, rw, req, "fake-prefiller:8000", []string{encoderURL.Host}, p2pRouting{}, api.apiType)

						assert.False(t, dispatched, "a failed fanout must not reach the P/D connector")
						assert.Equal(t, tt.wantClient, rw.Code, "body=%s", rw.Body.String())
					})
				}
			}
		})
	}
}

func TestExtractMMItemsConvertsAnthropicImages(t *testing.T) {
	messages, err := json.Marshal([]any{
		map[string]any{"role": "system", "content": []any{
			map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/system.png"}},
		}},
		map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "look"},
			map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/a.png"}},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": "https://example.com/chat.png"}},
			map[string]any{"type": "tool_result", "tool_use_id": "toolu_1", "content": []any{
				map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": "aaaa"}},
				map[string]any{"type": "image", "source": map[string]any{"media_type": "image/gif", "data": "bbbb"}},
				map[string]any{"type": "image", "source": map[string]any{"type": "base64", "data": "cccc"}},
				map[string]any{"type": "image", "source": map[string]any{"url": "https://example.com/bare.png"}},
				map[string]any{"type": "tool_result", "content": []any{
					map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/deep.png"}},
				}},
			}},
		}},
		map[string]any{"role": "assistant", "content": []any{
			map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/assistant.png"}},
			map[string]any{"type": "tool_result", "tool_use_id": "toolu_2", "content": []any{
				map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/assistant-tool.png"}},
			}},
		}},
	})
	require.NoError(t, err)

	items := extractMMItems(log.Log, map[string]any{"messages": json.RawMessage(messages)}, reqcommon.APITypeMessages)
	urls := make([]any, 0, len(items))
	for _, item := range items {
		assert.Equal(t, reqcommon.PartTypeImageURL, item["type"])
		urls = append(urls, item["image_url"])
	}
	// A user turn's tool_result images come before its own, the order vLLM
	// renders them in.
	assert.Equal(t, []any{
		map[string]any{"url": "data:image/png;base64,aaaa"},
		map[string]any{"url": "data:image/gif;base64,bbbb"},
		map[string]any{"url": "data:image/jpeg;base64,cccc"},
		map[string]any{"url": "https://example.com/bare.png"},
		map[string]any{"url": "https://example.com/a.png"},
		map[string]any{"url": "https://example.com/assistant.png"},
	}, urls)

	// A chat completion does not speak Anthropic image blocks.
	chat, err := json.Marshal([]any{
		map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/a.png"}},
		}},
	})
	require.NoError(t, err)
	assert.Empty(t, extractMMItems(log.Log, map[string]any{"messages": json.RawMessage(chat)}, reqcommon.APITypeChatCompletions))
}
