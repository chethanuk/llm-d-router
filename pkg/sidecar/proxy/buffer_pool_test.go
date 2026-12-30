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
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

type countingResponseWriter struct {
	header  http.Header
	written int
}

func (w *countingResponseWriter) Header() http.Header { return w.header }
func (w *countingResponseWriter) WriteHeader(int)     {}
func (w *countingResponseWriter) Write(p []byte) (int, error) {
	w.written += len(p)
	return len(p), nil
}

// Not parallel: runtime.MemStats and GOMAXPROCS are process-wide.
func TestReverseProxies_NoCopyBufferAllocPerReply(t *testing.T) {
	// httputil.ReverseProxy allocates this much per reply without a BufferPool.
	const defaultCopyBufferSize = 32 * 1024

	decoderURL, err := url.Parse("http://decoder.invalid")
	require.NoError(t, err)
	server := NewProxy(Config{Port: "0", DecoderURL: decoderURL})

	for _, tc := range []struct {
		name    string
		handler func() (http.Handler, error)
	}{
		{
			name: "decoder",
			handler: func() (http.Handler, error) {
				return server.createDecoderProxyHandler(decoderURL, false), nil
			},
		},
		{
			name:    "prefiller",
			handler: func() (http.Handler, error) { return server.prefillerProxyHandler("prefiller.invalid:8000") },
		},
		{
			name:    "encoder",
			handler: func() (http.Handler, error) { return server.encoderProxyHandler("encoder.invalid:8000") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := tc.handler()
			require.NoError(t, err)
			reverseProxy, ok := handler.(*httputil.ReverseProxy)
			require.True(t, ok)
			require.Same(t, sharedProxyBufferPool, reverseProxy.BufferPool)

			payload := bytes.Repeat([]byte("a"), 128)
			reverseProxy.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        make(http.Header),
					ContentLength: int64(len(payload)),
					Body:          io.NopCloser(bytes.NewReader(payload)),
					Request:       r,
				}, nil
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			w := &countingResponseWriter{header: make(http.Header)}
			serve := func() {
				clear(w.header)
				reverseProxy.ServeHTTP(w, req)
			}

			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
			// Warm the pool before measuring.
			serve()

			const replies = 100
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range replies {
				serve()
			}
			runtime.ReadMemStats(&after)

			require.Equal(t, (replies+1)*len(payload), w.written)
			require.Less(t, (after.TotalAlloc-before.TotalAlloc)/replies, uint64(defaultCopyBufferSize))
		})
	}
}
