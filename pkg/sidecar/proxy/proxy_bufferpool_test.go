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
	"net/http/httputil"
	"net/url"
	"testing"
)

func TestSidecarProxiesUseSharedBufferPool(t *testing.T) {
	// Position-dependent payload: a uniform body would not catch
	// permutation or offset corruption in the pooled copy buffer.
	want := make([]byte, 64*1024)
	for i := range want {
		want[i] = byte(i ^ (i >> 8))
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(want)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	s := NewProxy(Config{Port: "0", DecoderURL: upstreamURL})
	decoder := s.createDecoderProxyHandler(upstreamURL, false)
	if decoder.BufferPool == nil {
		t.Fatal("decoder proxy must use the shared buffer pool")
	}
	prefiller, err := s.prefillerProxyHandler(upstreamURL.Host)
	if err != nil {
		t.Fatal(err)
	}
	reverseProxy, ok := prefiller.(*httputil.ReverseProxy)
	if !ok {
		t.Fatalf("prefiller handler is %T, want *httputil.ReverseProxy", prefiller)
	}
	if reverseProxy.BufferPool != decoder.BufferPool {
		t.Fatal("prefiller proxy must use the shared buffer pool")
	}

	recorder := httptest.NewRecorder()
	decoder.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("proxied response status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if !bytes.Equal(recorder.Body.Bytes(), want) {
		t.Fatalf("proxied body differs from upstream body: got %d bytes, want %d identical bytes", recorder.Body.Len(), len(want))
	}
}

