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

package http

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
)

func gzipped(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write([]byte(s))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

type response struct {
	encoding string
	body     []byte
}

// newEncodingTarget serves whatever response *next holds and reports each request's
// Accept-Encoding while the channel has room.
func newEncodingTarget(t *testing.T, next *atomic.Pointer[response]) (fwkdl.Endpoint, chan string) {
	t.Helper()
	accepts := make(chan string, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case accepts <- r.Header.Get("Accept-Encoding"):
		default: // nobody is reading them
		}
		resp := next.Load()
		if resp.encoding != "" {
			w.Header().Set("Content-Encoding", resp.encoding)
		}
		_, _ = w.Write(resp.body)
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{MetricsHost: u.Host}, nil), accepts
}

func newReadAllSource(t *testing.T) *HTTPDataSource[string] {
	t.Helper()
	parser := func(r io.Reader) (string, error) {
		b, err := io.ReadAll(r)
		return string(b), err
	}
	src, err := NewHTTPDataSource("http", "/metrics", TLSOptions{}, "test-source", "test", parser)
	require.NoError(t, err)
	return src
}

// The parser must see the decoded page whatever encoding the endpoint answers with.
func TestPollDecodesResponseEncoding(t *testing.T) {
	const page = "# TYPE up gauge\nup 1\n"
	zipped := gzipped(t, page)
	tests := []struct {
		name     string
		encoding string
		body     []byte
		want     string
		wantErr  string
	}{
		{name: "identity", body: []byte(page), want: page},
		{name: "invalid gzip header", encoding: "gzip", body: []byte("this is not a gzip stream"), wantErr: "gzip: invalid header"},
		{name: "gzip", encoding: "gzip", body: zipped, want: page},
		{name: "truncated gzip trailer", encoding: "gzip", body: zipped[:len(zipped)-4], wantErr: "unexpected EOF"},
		{name: "gzip in upper case", encoding: "GZIP", body: zipped, want: page},
		{name: "truncated gzip header", encoding: "gzip", body: zipped[:5], wantErr: "unexpected EOF"},
		{name: "empty body", encoding: "gzip", want: ""},
		{name: "empty gzip member", encoding: "gzip", body: gzipped(t, ""), want: ""},
		{name: "unrequested encoding passes through", encoding: "br", body: []byte("raw"), want: "raw"},
	}
	// The cases share one source in order, so each runs on readers an earlier case,
	// failed or not, returned to the pool.
	var next atomic.Pointer[response]
	ep, accepts := newEncodingTarget(t, &next)
	src := newReadAllSource(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next.Store(&response{encoding: tt.encoding, body: tt.body})
			for range 2 {
				got, err := src.Poll(context.Background(), ep)
				require.Equal(t, "gzip", <-accepts, "the scrape must keep asking for compressed pages")
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, tt.want, got)
			}
		})
	}
}

// Concurrent scrapes of different endpoints must each read their own page.
func TestPollConcurrentGzipEndpoints(t *testing.T) {
	src := newReadAllSource(t)
	pages := []string{"a 1\n", "b 2\n", "c 3\n"}
	eps := make([]fwkdl.Endpoint, len(pages))
	for i, page := range pages {
		var next atomic.Pointer[response]
		next.Store(&response{encoding: "gzip", body: gzipped(t, page)})
		eps[i], _ = newEncodingTarget(t, &next)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 30 {
				n := (w + i) % len(pages)
				got, err := src.Poll(context.Background(), eps[n])
				if !assert.NoError(t, err) || !assert.Equal(t, pages[n], got) {
					return
				}
			}
		})
	}
	wg.Wait()
}

// A gzip scrape must reuse its decoder: a new one allocates a 4 KiB read buffer, and one
// per endpoint per refresh interval is what kept an idle EPP's GC busy.
func TestPollReusesGzipReaders(t *testing.T) {
	procs := runtime.GOMAXPROCS(1) // a goroutine moving between Ps can miss pooled values
	t.Cleanup(func() { runtime.GOMAXPROCS(procs) })
	runtime.GC() // empty the pool, so a decoder that skips it builds nothing and fails below
	runtime.GC()
	var built atomic.Int64
	orig := gzipReaderPool.New
	gzipReaderPool.New = func() any {
		built.Add(1)
		return orig()
	}
	t.Cleanup(func() { gzipReaderPool.New = orig })

	var next atomic.Pointer[response]
	next.Store(&response{encoding: "gzip", body: gzipped(t, "up 1\n")})
	ep, accepts := newEncodingTarget(t, &next)
	src := newReadAllSource(t)
	const scrapes = 200
	for range scrapes {
		_, err := src.Poll(context.Background(), ep)
		require.NoError(t, err)
		<-accepts
	}
	// sync.Pool may drop values (a quarter of them under -race), so allow that, not one per scrape.
	require.Positive(t, built.Load(), "gzip scrapes did not take decoders from the pool")
	require.Less(t, built.Load(), int64(scrapes/2))
}
