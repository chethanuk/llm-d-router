/*
Copyright 2025 The llm-d Authors.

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

package loader

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	testutils "github.com/llm-d/llm-d-router/test/utils"
)

const (
	gateOffExplicitProfileText = `
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- name: maxScore
  type: max-score-picker
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: maxScore
`
	gateOnExplicitProfileText = gateOffExplicitProfileText + `featureGates:
- flowControl
`
	gateOnDetectorAlreadyInProfileText = `
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- name: maxScore
  type: max-score-picker
- name: utilization-detector
  type: utilization-detector
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: maxScore
  - pluginRef: utilization-detector
featureGates:
- flowControl
`
)

// TestSaturationDetectorFilterInjectionFollowsFlowControlGate checks that the saturation detector is added to
// scheduling profiles as a filter only when the flowControl gate is on. The detector itself is still resolved
// in both modes.
func TestSaturationDetectorFilterInjectionFollowsFlowControlGate(t *testing.T) {
	// Not parallel because it modifies the global plugin registry.
	registerTestPlugins(t)
	RegisterFeatureGate(flowcontrol.FeatureGate, false)
	fwkplugin.Register("utilization-detector", fwkplugin.StabilityStable, func(name string, _ *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
		return &mockFilterDetector{mockPlugin{t: fwkplugin.TypedName{Name: name, Type: "utilization-detector"}}}, nil
	})
	t.Cleanup(func() {
		fwkplugin.Register("utilization-detector", fwkplugin.StabilityStable, func(name string, _ *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
			return &mockSaturationDetector{mockPlugin{t: fwkplugin.TypedName{Name: name, Type: "utilization-detector"}}}, nil
		})
	})

	testCases := []struct {
		name           string
		configText     string
		wantFilterRefs int
	}{
		{name: "gate_off_no_injection", configText: gateOffExplicitProfileText, wantFilterRefs: 0},
		{name: "gate_on_injected_once", configText: gateOnExplicitProfileText, wantFilterRefs: 1},
		{name: "gate_on_not_duplicated_when_referenced", configText: gateOnDetectorAlreadyInProfileText, wantFilterRefs: 1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			logger := logging.NewTestLogger()
			rawConfig, _, err := LoadRawConfig([]byte(tc.configText), logger)
			require.NoError(t, err)

			handle := testutils.NewTestHandle(context.Background())
			cfg, err := InstantiateAndConfigure(rawConfig, handle, logger)
			require.NoError(t, err)
			require.NotNil(t, cfg.SaturationDetector, "the detector is resolved regardless of the gate")

			require.Len(t, rawConfig.SchedulingProfiles, 1)
			got := 0
			for _, p := range rawConfig.SchedulingProfiles[0].Plugins {
				if p.PluginRef == "utilization-detector" {
					got++
				}
			}
			require.Equal(t, tc.wantFilterRefs, got, "profile plugins: %+v", rawConfig.SchedulingProfiles[0].Plugins)
		})
	}
}
