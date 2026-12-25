package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/log"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
)

func TestHandleECNIXLEncodesGenerateMedia(t *testing.T) {
	tests := []struct {
		name, path, body string
		apiType          reqcommon.APIType
	}{
		{
			name: "chat_control", path: reqcommon.PathChatCompletions, apiType: reqcommon.APITypeChatCompletions,
			body: `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.com/a.jpg"}}]}]}`,
		},
		{
			name: "generate_features", path: reqcommon.PathVLLMGenerate, apiType: reqcommon.APITypeVLLMGenerate,
			body: `{"model":"m","token_ids":[1,32000,32000,32000,2345],"features":{"mm_hashes":{"image":["h1"]},"mm_placeholders":{"image":[{"offset":1,"length":3}]},"kwargs_data":{"image":["AAAA"]}},"sampling_params":{"max_tokens":8}}`,
		},
		{
			name: "generate_content_parts", path: reqcommon.PathVLLMGenerate, apiType: reqcommon.APITypeVLLMGenerate,
			body: `{"model":"m","token_ids":[1,32000,2345],"content_parts":[{"type":"image_url","image_url":{"url":"https://example.com/a.jpg"},"uuid":"h1"}],"sampling_params":{"max_tokens":8}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var encoderPaths []string
			encoder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				encoderPaths = append(encoderPaths, r.URL.Path)
				mu.Unlock()
				_, _ = io.WriteString(w, `{"ec_transfer_params":{"h1":{"peer_host":"10.0.0.1"}}}`)
			}))
			defer encoder.Close()
			u, err := url.Parse(encoder.URL)
			require.NoError(t, err)
			srv := NewProxy(Config{Port: "0", DecoderURL: u})
			srv.logger = log.Log
			var prefill map[string]any
			srv.handlePDConnector = func(_ http.ResponseWriter, r *http.Request, _ string, _ p2pRouting, _ reqcommon.APIType) {
				require.NoError(t, json.NewDecoder(r.Body).Decode(&prefill))
			}
			req := httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
			srv.handleECNIXL(httptest.NewRecorder(), req, "prefill:8000", []string{u.Host}, p2pRouting{}, tt.apiType)

			require.NotNil(t, prefill, "request must reach prefill")
			require.Equal(t, []string{tt.path}, encoderPaths, "encoder requests")
			require.Contains(t, prefill, reqcommon.FieldECTransferParams)
		})
	}
}
