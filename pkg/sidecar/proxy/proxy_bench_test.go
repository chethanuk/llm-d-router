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
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

type discardResponseWriter struct{ header http.Header }

func (w *discardResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = http.Header{}
	}
	return w.header
}
func (w *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *discardResponseWriter) WriteHeader(int)             {}
func (w *discardResponseWriter) Flush()                      {}

// BenchmarkDecoderProxyServeHTTP measures a proxied 64 KiB response through
// the decoder handler, including the ReverseProxy copy buffer.
func BenchmarkDecoderProxyServeHTTP(b *testing.B) {
	body := bytes.Repeat([]byte("x"), 64*1024)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		b.Fatal(err)
	}
	decoder := NewProxy(Config{Port: "0", DecoderURL: upstreamURL}).createDecoderProxyHandler(upstreamURL, false)
	request := httptest.NewRequest(http.MethodGet, "/v1/models", nil)

	b.ReportAllocs()
	for b.Loop() {
		decoder.ServeHTTP(&discardResponseWriter{}, request.Clone(request.Context()))
	}
}

// BenchmarkDecoderProxyStreamingServeHTTP measures a streamed decoder
// response: 32 flushed 1 KiB chunks. The copy buffer is held for the whole
// response, so this covers the long-lived case the fixed-size benchmark
// does not: pooling saves the same single buffer allocation per response,
// spread over the stream lifetime.
func BenchmarkDecoderProxyStreamingServeHTTP(b *testing.B) {
	chunk := bytes.Repeat([]byte("x"), 1024)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		if !ok {
			return
		}
		for range 32 {
			_, _ = w.Write(chunk)
			flusher.Flush()
		}
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		b.Fatal(err)
	}
	decoder := NewProxy(Config{Port: "0", DecoderURL: upstreamURL}).createDecoderProxyHandler(upstreamURL, false)
	request := httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)

	b.ReportAllocs()
	for b.Loop() {
		decoder.ServeHTTP(&discardResponseWriter{}, request.Clone(request.Context()))
	}
}
