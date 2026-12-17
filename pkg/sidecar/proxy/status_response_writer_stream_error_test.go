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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"sigs.k8s.io/controller-runtime/pkg/log"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/sidecar/constants"
)

const (
	sseRoleChunk  = "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"
	sseTokenChunk = "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"
	sseStopChunk  = "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
	// The event vLLM writes when generation fails after the response started
	// (chat_completion/serving.py, GenerationError).
	sseErrorEvent = "data: {\"error\":{\"message\":\"Internal server error\",\"type\":\"InternalServerError\",\"param\":null,\"code\":500}}\n\n"
	sseDone       = "data: [DONE]\n\n"
)

// sseDecoder answers 200 text/event-stream and writes each chunk in its own
// flushed write, the way a model server streams after committing headers.
func sseDecoder(contentType string, chunks ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		for _, c := range chunks {
			_, _ = io.WriteString(w, c)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	})
}

// A decode response that commits 200 and then reports a failure as an SSE
// error event is a failed decode, as the EPP already classifies it.
func TestHandleNIXLV2SerialStreamedDecodeErrorEvent(t *testing.T) {
	errorEventSplit := sseErrorEvent[:17] // cut inside the JSON payload
	tests := []struct {
		name        string
		decoder     http.Handler
		wantBody    string
		wantDecodeE float64
	}{
		{
			name:        "normal_stream_is_not_a_decode_error",
			decoder:     sseDecoder("text/event-stream", sseRoleChunk, sseTokenChunk, sseStopChunk, sseDone),
			wantBody:    sseRoleChunk + sseTokenChunk + sseStopChunk + sseDone,
			wantDecodeE: 0,
		},
		{
			name:        "error_event_after_role_chunk",
			decoder:     sseDecoder("text/event-stream", sseRoleChunk, sseErrorEvent, sseDone),
			wantBody:    sseRoleChunk + sseErrorEvent + sseDone,
			wantDecodeE: 1,
		},
		{
			name:        "error_event_after_generated_tokens_charset_parameter",
			decoder:     sseDecoder("text/event-stream; charset=utf-8", sseRoleChunk, sseTokenChunk, sseErrorEvent, sseDone),
			wantBody:    sseRoleChunk + sseTokenChunk + sseErrorEvent + sseDone,
			wantDecodeE: 1,
		},
		{
			name:        "error_event_split_across_writes",
			decoder:     sseDecoder("text/event-stream", sseRoleChunk, errorEventSplit, sseErrorEvent[17:], sseDone),
			wantBody:    sseRoleChunk + sseErrorEvent + sseDone,
			wantDecodeE: 1,
		},
		{
			name: "crlf_line_endings",
			decoder: sseDecoder("text/event-stream",
				strings.ReplaceAll(sseRoleChunk, "\n", "\r\n"), strings.ReplaceAll(sseErrorEvent, "\n", "\r\n")),
			wantBody:    strings.ReplaceAll(sseRoleChunk+sseErrorEvent, "\n", "\r\n"),
			wantDecodeE: 1,
		},
		{
			name:        "two_error_events_count_once",
			decoder:     sseDecoder("text/event-stream", sseErrorEvent, sseErrorEvent, sseDone),
			wantBody:    sseErrorEvent + sseErrorEvent + sseDone,
			wantDecodeE: 1,
		},
		{
			name:        "json_body_naming_an_error_is_not_an_event_stream",
			decoder:     sseDecoder("application/json", `{"error":{"message":"x","code":500}}`),
			wantBody:    `{"error":{"message":"x","code":500}}`,
			wantDecodeE: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefill := httptest.NewServer(statusHandler(http.StatusOK, `{"kv_transfer_params":{}}`))
			defer prefill.Close()
			prefillURL, err := url.Parse(prefill.URL)
			require.NoError(t, err)

			s := NewProxy(Config{Port: "0", DecoderURL: prefillURL})
			s.logger = log.Log
			s.decoderProxy = tt.decoder

			body := textChatBody()
			body["stream"] = true
			spans := recordSpans(t)
			before := snapshotStageMetrics(t)
			rw := httptest.NewRecorder()
			s.handleNIXLV2(rw, chatRequest(t, body), prefillURL.Host, p2pRouting{}, reqcommon.APITypeChatCompletions)

			assert.Equal(t, http.StatusOK, rw.Code)
			assert.Equal(t, tt.wantBody, rw.Body.String(), "client bytes must pass through unchanged")
			assert.Equal(t, stageMetrics{prefillCount: 1, decodeCount: 1, decodeErrors: tt.wantDecodeE},
				snapshotStageMetrics(t).delta(before))
			assertDecodeSpanFailed(t, spans.Ended(), tt.wantDecodeE == 1)
		})
	}
}

func assertDecodeSpanFailed(t *testing.T, spans []sdktrace.ReadOnlySpan, want bool) {
	t.Helper()
	decode := newSpanTree(t, spans).span(t, "decode")
	assert.Equal(t, want, decode.Status().Code == codes.Error, "decode span status: %v", decode.Status())
}

// newStreamErrorProxy returns a proxy whose decoder streams an error event
// after 200, with a prefill server that answers prefillBody.
func newStreamErrorProxy(t *testing.T, prefillBody string, cfg Config) (*Server, string) {
	t.Helper()
	prefill := httptest.NewServer(statusHandler(http.StatusOK, prefillBody))
	t.Cleanup(prefill.Close)
	prefillURL, err := url.Parse(prefill.URL)
	require.NoError(t, err)
	cfg.Port, cfg.DecoderURL = "0", prefillURL
	s := NewProxy(cfg)
	s.logger = log.Log
	s.decoderProxy = sseDecoder("text/event-stream", sseRoleChunk, sseErrorEvent, sseDone)
	return s, prefillURL.Host
}

func streamingChatRequest(t *testing.T) *http.Request {
	t.Helper()
	body := textChatBody()
	body["stream"] = true
	return chatRequest(t, body)
}

// Every HTTP decode path judges its response with the same status writer, so an
// error event after 200 is a decode error on each of them.
func TestStreamedDecodeErrorEventEveryHTTPDecodePath(t *testing.T) {
	wantDelta := stageMetrics{prefillCount: 1, decodeCount: 1, decodeErrors: 1}

	t.Run("p2p_serial", func(t *testing.T) {
		spans := recordSpans(t)
		s, host := newStreamErrorProxy(t, `{"kv_transfer_params":{}}`, Config{})
		before := snapshotStageMetrics(t)
		rw := httptest.NewRecorder()
		s.handleP2P(rw, streamingChatRequest(t), host,
			p2pRouting{prefill: &p2pPeer{host: "127.0.0.1", port: p2pConnectorPort}}, reqcommon.APITypeChatCompletions)

		assert.Equal(t, http.StatusOK, rw.Code)
		assert.Equal(t, sseRoleChunk+sseErrorEvent+sseDone, rw.Body.String())
		assert.Equal(t, wantDelta, snapshotStageMetrics(t).delta(before))
		assertDecodeSpanFailed(t, spans.Ended(), true)
	})

	// This path has no decode span.
	t.Run("shared_storage_serial", func(t *testing.T) {
		s, host := newStreamErrorProxy(t, chatResponse("", "length", 1, 1), Config{})
		before := snapshotStageMetrics(t)
		rw := httptest.NewRecorder()
		s.handleSharedStorage(rw, streamingChatRequest(t), host, reqcommon.APITypeChatCompletions)

		assert.Equal(t, http.StatusOK, rw.Code)
		assert.Equal(t, sseRoleChunk+sseErrorEvent+sseDone, rw.Body.String())
		assert.Equal(t, wantDelta, snapshotStageMetrics(t).delta(before))
	})

	// MoRI-IO parallel dispatch buffers decode in a deferredCommitWriter and
	// commits it once prefill succeeds. This path sets no decode span status.
	t.Run("moriio_parallel_dispatch", func(t *testing.T) {
		s, host := newStreamErrorProxy(t, `{}`, Config{
			KVConnector:                constants.KVConnectorNIXLV2,
			MoRIIOWriteMode:            true,
			MoRIIOParallelDispatch:     true,
			MoRIIODecodePodIP:          "127.0.0.1",
			MoRIIODecodeNotifyPort:     61005,
			MoRIIODecodeHandshakePort:  6301,
			MoRIIOPrefillNotifyPort:    61006,
			MoRIIOPrefillHandshakePort: 6302,
			MoRIIOTPSize:               1,
			MoRIIODPSize:               1,
		})
		before := snapshotStageMetrics(t)
		rw := httptest.NewRecorder()
		s.handleNIXLV2(rw, streamingChatRequest(t), host, p2pRouting{}, reqcommon.APITypeChatCompletions)

		assert.Equal(t, http.StatusOK, rw.Code)
		assert.Equal(t, sseRoleChunk+sseErrorEvent+sseDone, rw.Body.String())
		assert.Equal(t, wantDelta, snapshotStageMetrics(t).delta(before))
	})

	// The error event makes decodeFailed() true, so the still-running prefill
	// is cancelled instead of running to the 30s grace period.
	t.Run("concurrent_non_streaming_cancels_prefill", func(t *testing.T) {
		spans := recordSpans(t)
		prefill := newHeldPrefill(t)
		decoder := sseDecoder("text/event-stream", sseRoleChunk, sseErrorEvent, sseDone)
		held := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-prefill.started
			decoder.ServeHTTP(w, r)
		})
		assert.Equal(t, wantDelta, runConcurrentPDAgainst(context.Background(), t, prefill, held, nil))
		assertDecodeSpanFailed(t, spans.Ended(), true)
	})

	// A streaming request holds decode output until prefill's outcome. An error
	// event commits decode's response and cancels prefill, as a 5xx does,
	// instead of waiting out the grace period and answering 504.
	t.Run("concurrent_streaming_commits_decode_error", func(t *testing.T) {
		spans := recordSpans(t)
		prefill := newHeldPrefill(t)
		decoder := sseDecoder("text/event-stream", sseRoleChunk, sseErrorEvent, sseDone)
		held := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-prefill.started
			decoder.ServeHTTP(w, r)
		})
		decoderURL, err := url.Parse("http://decoder:8000")
		require.NoError(t, err)
		s := NewProxy(Config{Port: "0", DecoderURL: decoderURL})
		s.logger = log.Log
		s.decoderProxy = held

		body := []byte(`{"model":"m","messages":[],"stream":true}`)
		req := httptest.NewRequest(http.MethodPost, reqcommon.PathChatCompletions, bytes.NewReader(body))
		before := snapshotStageMetrics(t)
		rw := httptest.NewRecorder()
		s.runConcurrentPD(rw, req, body, body, prefill.host(), constants.KVConnectorMooncake, true, nil, nil)

		prefill.requireCancelled(t)
		assert.Equal(t, http.StatusOK, rw.Code)
		assert.Equal(t, sseRoleChunk+sseErrorEvent+sseDone, rw.Body.String())
		var delta stageMetrics
		require.Eventually(t, func() bool {
			delta = snapshotStageMetrics(t).delta(before)
			return delta.prefillCount == 1
		}, concurrentPDTestWait, 10*time.Millisecond, "prefill sample was not recorded")
		assert.Equal(t, wantDelta, delta)
		assertDecodeSpanFailed(t, spans.Ended(), true)
	})
}

// readerFromRecorder is a recorder that, like net/http's response, can be fed
// with ReadFrom.
type readerFromRecorder struct{ *httptest.ResponseRecorder }

func (r readerFromRecorder) ReadFrom(src io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{r.ResponseRecorder}, src)
}

// The event-stream scan frames whole lines across writes, the way the EPP does.
func TestCaptureResponseStatusEventStreamError(t *testing.T) {
	oversized := "data: " + strings.Repeat("x", reqcommon.MaxSSELineBytes) + "\n\n"
	oversizedError := `data: {"error":{"code":500,"pad":"` + strings.Repeat("x", reqcommon.MaxSSELineBytes) + "\"}}\n\n"
	for _, tt := range []struct {
		name       string
		writes     []string
		readFrom   bool
		wantFailed bool
	}{
		{
			name:       "last_line_without_trailing_newline",
			writes:     []string{sseRoleChunk, strings.TrimSuffix(sseErrorEvent, "\n\n")},
			wantFailed: true,
		},
		{
			name:       "error_event_one_byte_per_write",
			writes:     strings.Split(sseRoleChunk+sseErrorEvent, ""),
			wantFailed: true,
		},
		{
			name:       "error_event_after_an_oversized_line_split_across_writes",
			writes:     []string{oversized[:len(oversized)-4], oversized[len(oversized)-4:], sseErrorEvent},
			wantFailed: true,
		},
		{
			// A partial line is held only up to 4 MiB, the EPP's line cap; past it
			// the line is dropped unclassified, as the EPP drops it.
			name:       "error_line_that_overflows_the_carry_is_dropped",
			writes:     []string{oversizedError[:len(oversizedError)-4], oversizedError[len(oversizedError)-4:], sseDone},
			wantFailed: false,
		},
		{
			name:       "error_line_over_the_cap_in_one_write_is_dropped",
			writes:     []string{oversizedError, sseDone},
			wantFailed: false,
		},
		{
			name:       "error_event_delivered_through_readfrom",
			writes:     []string{sseRoleChunk + sseErrorEvent},
			readFrom:   true,
			wantFailed: true,
		},
		{
			name:       "normal_stream_delivered_through_readfrom",
			writes:     []string{sseRoleChunk + sseDone},
			readFrom:   true,
			wantFailed: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			w, status := captureResponseStatus(readerFromRecorder{rec})
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			for _, chunk := range tt.writes {
				var err error
				if tt.readFrom {
					_, err = w.(io.ReaderFrom).ReadFrom(strings.NewReader(chunk))
				} else {
					_, err = io.WriteString(w, chunk)
				}
				require.NoError(t, err)
			}
			assert.Equal(t, strings.Join(tt.writes, ""), rec.Body.String(), "client bytes must pass through unchanged")
			assert.Equal(t, tt.wantFailed, status.failed())
		})
	}
}

// An empty event-stream body copied with ReadFrom still answers 200.
func TestCaptureResponseStatusEmptyEventStreamReadFrom(t *testing.T) {
	w, status := captureResponseStatus(readerFromRecorder{httptest.NewRecorder()})
	w.Header().Set("Content-Type", "text/event-stream")
	_, err := w.(io.ReaderFrom).ReadFrom(strings.NewReader(""))
	require.NoError(t, err)
	assert.False(t, status.failed())
}
