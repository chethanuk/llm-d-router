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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	sourcehttp "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/http"
)

// NGINX rejects a request line longer than one 8 KiB large_client_header_buffers buffer. The
// line is "GET " + target + " HTTP/1.1" + CRLF, so the configured path and its own query count
// against the same budget as the name[] query.
func TestFilteredScrapeRequestLineStaysInNginxBuffer(t *testing.T) {
	const (
		nginxBuffer  = 8 << 10
		lineOverhead = len("GET  HTTP/1.1\r\n")
		queryBytes   = 6000
	)
	names := namesWithEncodedLen(t, "fam", queryBytes)
	// padding makes the target exactly targetLen bytes: path + separator + name[] query.
	pathOf := func(prefix string, targetLen int) string {
		return prefix + strings.Repeat("p", targetLen-len(prefix)-1-queryBytes)
	}
	atLimit := nginxBuffer - lineOverhead

	tests := []struct {
		name         string
		path         string
		wantFiltered bool
	}{
		{name: "default_path", path: "/metrics", wantFiltered: true},
		{name: "long_path_at_limit", path: pathOf("/", atLimit), wantFiltered: true},
		{name: "long_path_one_byte_over", path: pathOf("/", atLimit+1)},
		{name: "existing_query_at_limit", path: pathOf("/metrics?q=", atLimit), wantFiltered: true},
		{name: "existing_query_one_byte_over", path: pathOf("/metrics?q=", atLimit+1)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotURI string
			var gotNames []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotURI, gotNames = r.RequestURI, r.URL.Query()["name[]"]
				_, _ = w.Write([]byte("# TYPE " + names[0] + " gauge\n" + names[0] + " 1\n"))
			}))
			defer srv.Close()
			u, err := url.Parse(srv.URL)
			require.NoError(t, err)
			ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{MetricsHost: u.Host}, nil)

			params, err := json.Marshal(map[string]any{"path": tc.path, "families": names, "filterByQueryParam": true})
			require.NoError(t, err)
			p, err := MetricsDataSourceFactory("metrics", fwkplugin.StrictDecoder(params), nil)
			require.NoError(t, err)
			_, err = p.(*sourcehttp.HTTPDataSource[PrometheusMetricMap]).Poll(context.Background(), ep)
			require.NoError(t, err)

			assert.Equal(t, tc.wantFiltered, len(gotNames) > 0, "name[] sent")
			assert.LessOrEqual(t, len(gotURI)+lineOverhead, nginxBuffer, "request line bytes")
		})
	}
}

// Through an HTTP proxy the request target is absolute-form, so scheme and authority count
// against the same budget as the path.
func TestRequestTargetBytesReservesProxyAuthority(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		proxied bool
		want    int
	}{
		{name: "direct", path: "/metrics", want: len("/metrics") + 1},
		{name: "direct_with_query", path: "/metrics?q=1", want: len("/metrics?q=1") + 1},
		{name: "proxied", path: "/metrics", proxied: true, want: len("/metrics") + 1 + maxProxyAuthorityBytes},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, requestTargetBytes(tc.path, tc.proxied))
		})
	}
	assert.GreaterOrEqual(t, maxProxyAuthorityBytes, len("https://")+253+len(":65535"))
}
