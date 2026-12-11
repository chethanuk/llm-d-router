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

package metrics

import (
	"bytes"
	"compress/gzip"
	"context"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/http"
)

// newScrapeTarget serves wideVLLMPage the way vLLM does: gzip-encoded when the client accepts it.
func newScrapeTarget(tb testing.TB) fwkdl.Endpoint {
	tb.Helper()
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write([]byte(wideVLLMPage))
	_ = zw.Close()
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(zipped.Bytes())
			return
		}
		_, _ = w.Write([]byte(wideVLLMPage))
	}))
	tb.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		tb.Fatal(err)
	}
	return fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{MetricsHost: u.Host}, nil)
}

func newScrapeSource(tb testing.TB) *http.HTTPDataSource[PrometheusMetricMap] {
	tb.Helper()
	parser, _ := newMetricsParser(nil)
	src, err := http.NewHTTPDataSource("http", "/metrics", http.TLSOptions{}, MetricsDataSourceType, "bench", parser)
	if err != nil {
		tb.Fatal(err)
	}
	return src
}

// scrape polls one endpoint the way the source does every refresh interval.
func scrape(tb testing.TB, src *http.HTTPDataSource[PrometheusMetricMap], ep fwkdl.Endpoint) {
	tb.Helper()
	got, err := src.Poll(context.Background(), ep)
	if err != nil {
		tb.Fatal(err)
	}
	if len(got) == 0 {
		tb.Fatal("scrape returned no families")
	}
}

// BenchmarkScrape measures one poll of one endpoint. The source does this for every
// endpoint every refresh interval, so its B/op sets the GC work of an idle EPP.
func BenchmarkScrape(b *testing.B) {
	src, ep := newScrapeSource(b), newScrapeTarget(b)
	b.ReportAllocs()
	for b.Loop() {
		scrape(b, src, ep)
	}
}

// countBuilt counts the values pool builds until the test ends. It pins GOMAXPROCS to 1,
// so a goroutine moving between Ps cannot miss pooled values, and empties the pool first,
// so code that stops using the pool builds nothing and fails the guard.
func countBuilt(t *testing.T, pool *sync.Pool) *atomic.Int64 {
	t.Helper()
	procs := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(procs) })
	runtime.GC() // the first GC moves pooled values to the victim cache, the second drops them
	runtime.GC()
	var built atomic.Int64
	orig := pool.New
	pool.New = func() any {
		built.Add(1)
		return orig()
	}
	t.Cleanup(func() { pool.New = orig })
	return &built
}

// A scrape must reuse parsers: a new parser allocates a 4 KiB read buffer, and one per
// endpoint per refresh interval is what kept an idle EPP's GC busy.
func TestScrapeReusesParsers(t *testing.T) {
	built := countBuilt(t, &textParserPool)
	src, ep := newScrapeSource(t), newScrapeTarget(t)
	const scrapes = 200
	for range scrapes {
		scrape(t, src, ep)
	}
	// sync.Pool may drop values (a quarter of them under -race), so allow that, not one per scrape.
	require.Positive(t, built.Load(), "scrapes did not take parsers from the pool")
	require.Less(t, built.Load(), int64(scrapes/2))
}

// A pooled parser must not carry state from an earlier parse, failed or not.
func TestParseMetricsAfterFailedParse(t *testing.T) {
	procs := runtime.GOMAXPROCS(1) // keep reuse on one P, so the failed parser is likely the next one
	t.Cleanup(func() { runtime.GOMAXPROCS(procs) })
	const good = "# TYPE a histogram\na_bucket{le=\"1\"} 1\na_bucket{le=\"+Inf\"} 2\na_sum 3\na_count 2\n"
	first, err := parseMetrics(strings.NewReader(good))
	require.NoError(t, err)
	want := first["a"].String()
	tests := []struct {
		name string
		page string
	}{
		{name: "truncated label set", page: "a_bucket{le="},
		{name: "invalid bucket bound", page: "# TYPE a histogram\na_bucket{le=\"x\"} 1\n"},
		{name: "invalid value", page: "b one\n"},
		{name: "histogram cut after a bucket", page: "# TYPE a histogram\na_bucket{le=\"1\"} 1\na_sum x\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseMetrics(strings.NewReader(tt.page))
			require.Error(t, err)
			got, err := parseMetrics(strings.NewReader(good))
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, want, got["a"].String())
		})
	}
	require.Equal(t, want, first["a"].String(), "a later parse changed an earlier result")
}
