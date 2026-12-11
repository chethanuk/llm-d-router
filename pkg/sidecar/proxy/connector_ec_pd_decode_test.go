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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/log"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/sidecar/constants"
)

// TestECPDDecodeBodyAfterPrefill verifies that, behind the encoder stage, the
// shared-storage, offloading and mooncake P/D connectors keep
// ec_transfer_params on the prefill request (prefill consumes the encoder
// cache) and drop it from every decode request (decode has no ECConnector).
func TestECPDDecodeBodyAfterPrefill(t *testing.T) {
	tests := []struct {
		name         string
		kvConnector  string
		wantDecodes  int
		wantKVParams bool
	}{
		// The mock decoder answers cache_threshold, forcing shared-storage past its
		// decode-first attempt to prefill and a second decode.
		{name: "shared_storage", kvConnector: constants.KVConnectorSharedStorage, wantDecodes: 2},
		{name: "offloading_p2p", kvConnector: constants.KVConnectorOffloading, wantDecodes: 1, wantKVParams: true},
		{name: "mooncake", kvConnector: constants.KVConnectorMooncake, wantDecodes: 1, wantKVParams: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prefillBodies := make(chan []byte, 4)
			decodeBodies := make(chan []byte, 4)
			recorder := func(out chan<- []byte, resp string) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					buf, _ := io.ReadAll(r.Body)
					out <- buf
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(resp))
				}
			}

			encoderBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"choices":[{"message":{"content":""}}],"ec_transfer_params":{"hash-0":{"peer_host":"10.0.0.1"}}}`))
			}))
			defer encoderBackend.Close()
			prefillBackend := httptest.NewServer(recorder(prefillBodies, `{"choices":[]}`))
			defer prefillBackend.Close()
			// shared-storage tries decode first (runPDPipeline sets cache_hit_threshold);
			// cache_threshold sends it on to prefill and the decode after prefill.
			// The cache_threshold reply models a decoder that honours cache_hit_threshold.
			// vLLM v0.34.0 does not, so there the decode-first attempt completes on the decoder.
			decodeBackend := httptest.NewServer(recorder(decodeBodies, `{"choices":[{"finish_reason":"cache_threshold"}]}`))
			defer decodeBackend.Close()
			bootstrap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"0": {"engine_id": "test-engine", "worker_addr": {"0": {"0": "10.0.0.1:5000"}}}}`))
			}))
			defer bootstrap.Close()

			encoderURL, err := url.Parse(encoderBackend.URL)
			require.NoError(t, err)
			decodeURL, err := url.Parse(decodeBackend.URL)
			require.NoError(t, err)
			bootstrapURL, err := url.Parse(bootstrap.URL)
			require.NoError(t, err)
			bootstrapPort, err := strconv.Atoi(bootstrapURL.Port())
			require.NoError(t, err)

			srv := NewProxy(Config{Port: "0", DecoderURL: decodeURL, KVConnector: tc.kvConnector, MooncakeBootstrapPort: bootstrapPort})
			srv.logger = log.Log
			srv.decoderProxy = httputil.NewSingleHostReverseProxy(decodeURL)

			prefillURL, err := url.Parse(prefillBackend.URL)
			require.NoError(t, err)
			prefillPort, err := strconv.Atoi(prefillURL.Port())
			require.NoError(t, err)
			p2p := p2pRouting{prefill: &p2pPeer{host: prefillURL.Hostname(), port: prefillPort}}

			reqBody, _ := json.Marshal(userMessageRequest(imageURLItem("https://example.com/img.jpg")))
			httpReq := httptest.NewRequest(http.MethodPost, reqcommon.PathChatCompletions, io.NopCloser(bytes.NewReader(reqBody)))
			rw := httptest.NewRecorder()

			srv.handleECNIXL(rw, httpReq, prefillURL.Host, []string{encoderURL.Host}, p2p, reqcommon.APITypeChatCompletions)
			require.Equal(t, http.StatusOK, rw.Code, rw.Body.String())

			// Mooncake sends prefill concurrently, so it can land after the handler returns.
			var prefillRaw []byte
			select {
			case prefillRaw = <-prefillBodies:
			case <-time.After(5 * time.Second):
				t.Fatal("prefill backend received no request")
			}
			// Decode has returned once handleECNIXL does; no decode request may carry the field.
			require.Len(t, decodeBodies, tc.wantDecodes, "decode request count")
			var prefill map[string]any
			require.NoError(t, json.Unmarshal(prefillRaw, &prefill))
			assert.Contains(t, prefill[reqcommon.FieldECTransferParams], "hash-0", "prefill body ec_transfer_params")
			for i := 1; len(decodeBodies) > 0; i++ {
				var decode map[string]any
				require.NoError(t, json.Unmarshal(<-decodeBodies, &decode))
				assert.Contains(t, decode, "messages", "decode body keeps the request")
				assert.NotContains(t, decode, reqcommon.FieldECTransferParams, "decode body ec_transfer_params presence")
				// The last decode follows prefill and must carry its KV params.
				if tc.wantKVParams && i == tc.wantDecodes {
					assert.Contains(t, decode, reqcommon.FieldKVTransferParams, "decode after prefill keeps kv_transfer_params")
				}
			}
		})
	}
}
