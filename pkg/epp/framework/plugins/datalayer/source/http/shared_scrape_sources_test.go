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

package http_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrgpu "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/gpu"
	attrmetrics "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/metrics"
	attrmodels "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/models"
	extractordcgm "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/dcgm"
	extractormodels "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/extractor/models"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/dcgm"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/http"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/models"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/profilehandler/single"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/endpointattribute"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
)

const (
	sourceInterval  = 50 * time.Millisecond
	sourceIntervals = 3
)

// fetchesPerRun counts the scrapes of sourceIntervals intervals.
func fetchesPerRun(servers *modelServers, interval time.Duration) int {
	from := time.Now()
	time.Sleep(sourceIntervals * interval)
	return len(servers.between(from, time.Now()))
}

func TestModelsSource_FetchesPerInterval(t *testing.T) {
	type modelsSource = http.HTTPDataSource[*extractormodels.ModelResponse]
	tests := []struct {
		name             string
		params           string
		responderDefault bool          // the source models-responder creates when none is configured
		interval         time.Duration // of the source, if not the base tick
		want             int           // scrapes per interval
	}{
		{name: "default", params: `{}`, want: 1},
		{name: "default_with_interval", params: `{"interval":"200ms"}`, interval: 200 * time.Millisecond, want: 1},
		{name: "responder_default", responderDefault: true, want: 1},
		{name: "explicit_auto", params: `{"sharedScrapeTTL":"auto"}`, want: 1},
		{name: "off_with_zero", params: `{"sharedScrapeTTL":"0s"}`, want: 8},
		{name: "off_with_empty", params: `{"sharedScrapeTTL":""}`, want: 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				interval := cmp.Or(tc.interval, sourceInterval)
				var src *modelsSource
				if tc.responderDefault {
					var err error
					src, err = models.NewDefaultHTTPModelsDataSource("models")
					require.NoError(t, err)
				} else {
					p, err := models.ModelDataSourceFactory("models", fwkplugin.StrictDecoder(json.RawMessage(tc.params)), nil)
					require.NoError(t, err)
					src = p.(*modelsSource)
				}
				body := func(adapter string) string {
					return fmt.Sprintf(`{"object":"list","data":[{"id":"base"},{"id":%q,"parent":"base"}]}`, adapter)
				}
				servers := &modelServers{start: time.Now(), body: body("first")}
				src.SetClient(servers)
				rt := startRuntime(t, sourceInterval, datalayer.DataSourceConfig{
					Plugin:     src,
					Extractors: []fwkplugin.Plugin{extractormodels.NewModelExtractor()},
				})
				metas := ranksOf("10.0.0.1", 8)
				for i, meta := range metas {
					// The source reads the shared inference port, whatever the metrics port.
					meta.MetricsHost = fmt.Sprintf("10.0.0.1:%d", 9000+i)
				}
				eps, stop := poll(t, rt, 7*time.Millisecond, metas...)
				defer stop()
				requireModels := func(adapter string) {
					t.Helper()
					synctest.Wait()
					for _, ep := range eps {
						got, ok := fwkdl.ReadAttribute[attrmodels.ModelDataCollection](ep.GetAttributes(), attrmodels.ModelsAttributeKey)
						require.True(t, ok, ep.GetMetadata().GetID())
						require.Equal(t, attrmodels.ModelDataCollection{{ID: "base"}, {ID: adapter, Parent: "base"}}, got, ep.GetMetadata().GetID())
					}
				}

				time.Sleep(2 * interval)
				assert.Equal(t, tc.want*sourceIntervals, fetchesPerRun(servers, interval))
				requireModels("first")

				servers.answer("", errors.New("503"))
				assert.Equal(t, tc.want*sourceIntervals, fetchesPerRun(servers, interval), "a failed scrape is not retried by each rank")
				requireModels("first")

				servers.answer(body("second"), nil)
				time.Sleep(interval)
				requireModels("second")
			})
		})
	}
}

func TestDCGMSource_FetchesPerInterval(t *testing.T) {
	// Every payload lists all pods of the node, as its exporter does.
	utilization := func(busy int, idle string, idleUtil int) map[string]int {
		utils := map[string]int{}
		for i := range 8 {
			utils[fmt.Sprintf("pod-%d", i)] = busy + i
		}
		utils[idle] = idleUtil
		return utils
	}
	body := func(utils map[string]int) string {
		var b strings.Builder
		b.WriteString("# TYPE DCGM_FI_DEV_GPU_UTIL gauge\n")
		for pod, util := range utils {
			fmt.Fprintf(&b, "DCGM_FI_DEV_GPU_UTIL{namespace=\"ns\",pod=%q} %d\n", pod, util)
		}
		return b.String()
	}
	ranksOfPods := func(n, ranks int) []*fwkdl.EndpointMetadata {
		var metas []*fwkdl.EndpointMetadata
		for i := range n {
			for _, meta := range ranksOf(fmt.Sprintf("10.0.0.%d", i), ranks) {
				meta.Name = fmt.Sprintf("pod-%d", i)
				meta.NodeAddress = "192.168.0.1"
				metas = append(metas, meta)
			}
		}
		return metas
	}
	tests := []struct {
		name     string
		params   string
		metas    []*fwkdl.EndpointMetadata
		interval time.Duration // of the source, if not the base tick
		want     int           // scrapes per interval
	}{
		{name: "eight_ranks_of_one_pod", params: `{}`, metas: ranksOfPods(1, 8), want: 1},
		{name: "eight_ranks_of_one_pod_with_interval", params: `{"interval":"200ms"}`, metas: ranksOfPods(1, 8), interval: 200 * time.Millisecond, want: 1},
		{name: "four_ranks_of_two_pods", params: `{}`, metas: ranksOfPods(2, 4), want: 2},
		{name: "eight_pods_of_one_node", params: `{"useNodeAddress":true}`, metas: ranksOfPods(8, 1), want: 1},
		{name: "eight_sidecars", params: `{}`, metas: ranksOfPods(8, 1), want: 8},
		{name: "explicit_auto", params: `{"sharedScrapeTTL":"auto"}`, metas: ranksOfPods(1, 8), want: 1},
		{name: "off_with_zero", params: `{"sharedScrapeTTL":"0s"}`, metas: ranksOfPods(1, 8), want: 8},
		{name: "off_with_empty", params: `{"sharedScrapeTTL":""}`, metas: ranksOfPods(1, 8), want: 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scorer, err := endpointattribute.EndpointAttributeScorerFactory("gpu", json.NewDecoder(strings.NewReader(
				`{"attributeKey":"GPUUtilization","producer":"dcgm-extractor","algorithm":{"type":"linear_lower_is_better","normalization":{"fixedRange":{"min":0,"max":1}}}}`)), nil)
			require.NoError(t, err)
			scheduler := scheduling.NewSchedulerWithConfig(scheduling.NewSchedulerConfig(single.NewSingleProfileHandler(),
				map[string]fwksched.SchedulerProfile{"default": scheduling.NewSchedulerProfile().
					WithScorers(scheduling.NewWeightedScorer(scorer.(fwksched.Scorer), 1)).
					WithPicker(maxscore.NewMaxScorePicker(1))}))

			synctest.Test(t, func(t *testing.T) {
				interval := cmp.Or(tc.interval, sourceInterval)
				p, err := dcgm.DCGMDataSourceFactory("dcgm", fwkplugin.StrictDecoder(json.RawMessage(tc.params)), nil)
				require.NoError(t, err)
				src := p.(*metricsSource)
				before := utilization(50, "pod-0", 10)
				servers := &modelServers{start: time.Now(), body: body(before)}
				src.SetClient(servers)
				rt := startRuntime(t, sourceInterval, datalayer.DataSourceConfig{
					Plugin:     src,
					Extractors: []fwkplugin.Plugin{extractordcgm.NewDCGMExtractor()},
				})
				eps, stop := poll(t, rt, 7*time.Millisecond, tc.metas...)
				defer stop()
				requireUtilization := func(utils map[string]int, idle string) {
					t.Helper()
					synctest.Wait()
					candidates := make([]fwksched.Endpoint, 0, len(eps))
					for _, ep := range eps {
						meta := ep.GetMetadata()
						got, ok := fwkdl.ReadAttribute[attrmetrics.ScalarMetricValue](ep.GetAttributes(), attrgpu.GPUUtilizationDataKey)
						require.True(t, ok, meta.GetID())
						require.InDelta(t, float64(utils[meta.Name])/100, float64(got), 1e-9, meta.GetID())
						candidates = append(candidates, fwksched.NewEndpoint(meta, ep.GetMetrics(), ep.GetAttributes()))
					}
					result, err := scheduler.Schedule(t.Context(), &fwksched.InferenceRequest{RequestID: "r", TargetModel: "m"}, candidates)
					require.NoError(t, err)
					require.Equal(t, idle, result.ProfileResults["default"].TargetEndpoints[0].GetMetadata().Name, "the scheduler picks the idle pod")
				}

				time.Sleep(2 * interval)
				assert.Equal(t, tc.want*sourceIntervals, fetchesPerRun(servers, interval))
				requireUtilization(before, "pod-0")

				servers.answer("", errors.New("503"))
				assert.Equal(t, tc.want*sourceIntervals, fetchesPerRun(servers, interval), "a failed scrape is not retried by each rank")
				requireUtilization(before, "pod-0")

				idle := tc.metas[len(tc.metas)-1].Name
				after := utilization(60, idle, 20)
				servers.answer(body(after), nil)
				time.Sleep(interval)
				requireUtilization(after, idle)
			})
		})
	}
}
