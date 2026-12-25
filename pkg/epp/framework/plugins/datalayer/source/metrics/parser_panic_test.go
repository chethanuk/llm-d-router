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

package metrics_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer/mocks"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/metrics"
)

const goodPage = "# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting 3\n"

// undeclaredExtractor does not implement metrics.FamilyReader, so its source
// parses the whole page.
type undeclaredExtractor struct{}

func (undeclaredExtractor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "undeclared-extractor", Name: "undeclared"}
}

func (undeclaredExtractor) Extract(context.Context, fwkdl.PollInput[metrics.PrometheusMetricMap]) error {
	return nil
}

// reportingSource sends the result of each poll to polls.
type reportingSource struct {
	fwkdl.PollingDispatcher
	polls chan error
}

func (s reportingSource) Dispatch(ctx context.Context, ep fwkdl.Endpoint) error {
	err := s.PollingDispatcher.Dispatch(ctx, ep)
	s.polls <- err
	return err
}

// polledServer is a model server polled by its own collector.
type polledServer struct {
	page   atomic.Pointer[string]
	ticker *mocks.Ticker
	polls  chan error
}

func startPolledServer(t *testing.T, name string, extractors []fwkplugin.Plugin) *polledServer {
	t.Helper()
	s := &polledServer{ticker: mocks.NewTicker(), polls: make(chan error, 1)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, *s.page.Load())
	}))
	t.Cleanup(srv.Close)

	source, err := metrics.MetricsDataSourceFactory(name, nil, nil)
	require.NoError(t, err)
	dispatcher, ok := source.(fwkdl.PollingDispatcher)
	require.True(t, ok)
	for _, ext := range extractors {
		require.NoError(t, dispatcher.AppendExtractor(ext))
	}

	ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{
		ID:          types.NamespacedName{Namespace: "default", Name: name},
		Address:     "127.0.0.1",
		MetricsHost: srv.Listener.Addr().String(),
	}, nil)
	collector := datalayer.NewCollector()
	require.NoError(t, collector.Start(t.Context(), s.ticker, ep,
		[]fwkdl.PollingDispatcher{reportingSource{PollingDispatcher: dispatcher, polls: s.polls}}))
	t.Cleanup(collector.Stop)
	return s
}

// poll serves page and returns the error of one poll.
func (s *polledServer) poll(t *testing.T, page string) error {
	t.Helper()
	s.page.Store(&page)
	s.ticker.Tick()
	select {
	case err := <-s.polls:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the collector stopped polling")
		return nil
	}
}

// A parser panic would end the test binary, because the collector goroutine has
// no recover.
func TestCollectorSurvivesMalformedMetricsPage(t *testing.T) {
	sources := []struct {
		name       string
		extractors []fwkplugin.Plugin
	}{
		{name: "no_extractor"},
		{name: "undeclared_extractor", extractors: []fwkplugin.Plugin{undeclaredExtractor{}}},
	}
	pages := []struct {
		name    string
		page    string
		wantErr string
	}{
		{name: "syntax_error", page: "a{ 1\n", wantErr: "text format parsing error"},
		{
			name:    "quoted_name_after_other_family",
			page:    "# TYPE a summary\na_total 1\n{\"a\",l=\"v\"} 1\n",
			wantErr: "metrics text parser panicked",
		},
		{
			name:    "empty_braces_after_histogram_type",
			page:    "# TYPE vllm:num_requests_waiting histogram\n{} 1\n",
			wantErr: "metrics text parser panicked",
		},
	}
	for _, source := range sources {
		for _, tt := range pages {
			t.Run(source.name+"_"+tt.name, func(t *testing.T) {
				server := startPolledServer(t, "server", source.extractors)
				healthy := startPolledServer(t, "healthy", source.extractors)

				require.NoError(t, server.poll(t, goodPage))
				require.ErrorContains(t, server.poll(t, tt.page), tt.wantErr)
				require.NoError(t, healthy.poll(t, goodPage), "another server must still be polled")
				require.NoError(t, server.poll(t, goodPage), "the server must recover")
			})
		}
	}
}
