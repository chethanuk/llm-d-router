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

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/coordinator/config"
	"github.com/llm-d/llm-d-router/pkg/coordinator/gateway"
	coordmetrics "github.com/llm-d/llm-d-router/pkg/coordinator/metrics"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
	"github.com/llm-d/llm-d-router/pkg/coordinator/steps"
)

func TestMediaFetchErrorStatus(t *testing.T) {
	const hostMessage = "image origin requires a different credential"
	const renderMessage = "render rejected the image dimensions"
	var pixel bytes.Buffer
	require.NoError(t, png.Encode(&pixel, image.NewGray(image.Rect(0, 0, 1, 1))))

	for _, tc := range []struct {
		name       string
		hostStatus int
		wantStatus int
		wantMetric string
	}{
		{"unauthorized", http.StatusUnauthorized, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream4xx},
		{"forbidden", http.StatusForbidden, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream4xx},
		{"not_found", http.StatusNotFound, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream4xx},
		{"rate_limited", http.StatusTooManyRequests, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream4xx},
		{"internal_server_error", http.StatusInternalServerError, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream5xx},
		{"service_unavailable", http.StatusServiceUnavailable, http.StatusBadGateway, coordmetrics.ErrorCodeUpstream5xx},
		{"connection_refused", 0, http.StatusBadGateway, ""},
		{"valid_image", http.StatusOK, http.StatusOK, ""},
		{"render_rejection", http.StatusOK, http.StatusUnprocessableEntity, ""},
		{"bad_url", 0, http.StatusBadRequest, ""},
		{"disallowed_host", 0, http.StatusBadRequest, ""},
		{"wrong_content_type", http.StatusOK, http.StatusBadRequest, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := newMetricsRegistry(t)
			var fetched, dialed atomic.Bool
			imageHost := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/"+tc.name {
					http.NotFound(w, r)
					return
				}
				fetched.Store(true)
				switch {
				case tc.hostStatus >= http.StatusBadRequest:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.hostStatus)
					_, _ = fmt.Fprintf(w, `{"error":{"message":%q}}`, hostMessage)
				case tc.name == "wrong_content_type":
					w.Header().Set("Content-Type", "text/plain")
					_, _ = io.WriteString(w, "not an image")
				default:
					w.Header().Set("Content-Type", "image/png")
					_, _ = w.Write(pixel.Bytes())
				}
			}))
			t.Cleanup(imageHost.Close)

			// The media step clones the default transport. Supply an HTTPS
			// dialer only for this fixture so no private interface or DNS is needed.
			original := http.DefaultTransport
			transport := imageHost.Client().Transport.(*http.Transport).Clone()
			dialer := &tls.Dialer{Config: transport.TLSClientConfig}
			transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr != imageHost.Listener.Addr().String() {
					return nil, fmt.Errorf("unexpected fixture address %q", addr)
				}
				dialed.Store(true)
				if tc.name == "connection_refused" {
					return nil, syscall.ECONNREFUSED
				}
				return dialer.DialContext(ctx, network, addr)
			}
			http.DefaultTransport = transport
			t.Cleanup(func() { http.DefaultTransport = original })

			params := map[string]any{"allowed_image_content_types": []any{"image/png"}}
			imageURL := imageHost.URL + "/" + tc.name
			switch tc.name {
			case "bad_url":
				imageURL = "https://%zz/" + tc.name
			case "disallowed_host":
				params["allowed_domains"] = []any{"different-host.invalid"}
			}
			media, err := steps.NewReplaceMediaURLsStep(nil, params)
			require.NoError(t, err)
			pipelineSteps := []pipeline.Step{media}
			if tc.name == "render_rejection" {
				renderHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, _ = fmt.Fprintf(w, `{"error":{"message":%q}}`, renderMessage)
				}))
				t.Cleanup(renderHost.Close)
				render, err := steps.NewRenderStep(nil, map[string]any{"address": renderHost.URL})
				require.NoError(t, err)
				pipelineSteps = append(pipelineSteps, render)
			}

			gw := gateway.NewWithTransport(&http.Transport{}, stubGatewayURL)
			srv, err := New(config.ServerConfig{}, pipeline.New(pipelineSteps), gw)
			require.NoError(t, err)
			body := fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":%q}}]}]}`, imageURL)
			req := httptest.NewRequest(http.MethodPost, reqcommon.PathChatCompletions, strings.NewReader(body)).WithContext(t.Context())
			rec := httptest.NewRecorder()
			srv.httpServer.Handler.ServeHTTP(rec, req)

			require.Equal(t, tc.hostStatus != 0, fetched.Load(), "image host reached")
			require.Equal(t, tc.hostStatus != 0 || tc.name == "connection_refused", dialed.Load(), "image dial attempted")
			assert.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), hostMessage)
			if tc.name == "render_rejection" {
				assert.Contains(t, rec.Body.String(), renderMessage)
			}
			if tc.wantMetric != "" {
				labels := map[string]string{"model_name": "m", "error_code": tc.wantMetric}
				require.InDelta(t, 1, promtestutil.ToFloat64(mustCounter(t, reg, "llm_d_coordinator_request_error_total", labels)), 1e-9)
				labels = map[string]string{"step": steps.ReplaceMediaURLsStepName, "error_code": tc.wantMetric}
				require.InDelta(t, 1, promtestutil.ToFloat64(mustCounter(t, reg, "llm_d_coordinator_step_errors_total", labels)), 1e-9)
			}
		})
	}
}
