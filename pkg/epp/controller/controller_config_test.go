/*
Copyright 2025 The Kubernetes Authors.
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

package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	apixv1 "github.com/llm-d/llm-d-router/apix/v1"
	"github.com/llm-d/llm-d-router/apix/v1alpha2"
)

func TestNewControllerConfig(t *testing.T) {
	c := NewControllerConfig(true)
	if !c.startCrdReconcilers {
		t.Error("expected startCrdReconcilers to be true")
	}

	c = NewControllerConfig(false)
	if c.startCrdReconcilers {
		t.Error("expected startCrdReconcilers to be false")
	}
}

func TestPopulateWithDiscovery(t *testing.T) {
	tests := []struct {
		name                        string
		apiResourceLists            []*metav1.APIResourceList
		wantInferenceObjective      bool
		wantInferenceModelRewrite   bool
		wantInferenceObjectiveGV    schema.GroupVersion
		wantInferenceModelRewriteGV schema.GroupVersion
		wantV1InferenceObjective    bool
		wantSecondaryObjectiveGV    schema.GroupVersion
	}{
		{
			name: "Both resources exist in llm-d group",
			apiResourceLists: []*metav1.APIResourceList{
				{
					GroupVersion: v1alpha2.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceObjective"},
						{Kind: "InferenceModelRewrite"},
					},
				},
			},
			wantInferenceObjective:      true,
			wantInferenceModelRewrite:   true,
			wantInferenceObjectiveGV:    inferenceAPIGV,
			wantInferenceModelRewriteGV: inferenceAPIGV,
		},
		{
			name: "Resources do not exist",
			apiResourceLists: []*metav1.APIResourceList{
				{
					GroupVersion: v1alpha2.GroupVersion.String(),
					APIResources: []metav1.APIResource{},
				},
			},
			wantInferenceObjective:      false,
			wantInferenceModelRewrite:   false,
			wantInferenceObjectiveGV:    schema.GroupVersion{},
			wantInferenceModelRewriteGV: schema.GroupVersion{},
		},
		{
			name: "Only InferenceObjective exists in llm-d group",
			apiResourceLists: []*metav1.APIResourceList{
				{
					GroupVersion: v1alpha2.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceObjective"},
					},
				},
			},
			wantInferenceObjective:      true,
			wantInferenceModelRewrite:   false,
			wantInferenceObjectiveGV:    inferenceAPIGV,
			wantInferenceModelRewriteGV: schema.GroupVersion{},
		},
		{
			name: "v1 InferenceObjective served alongside v1alpha2",
			apiResourceLists: []*metav1.APIResourceList{
				{
					GroupVersion: v1alpha2.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceObjective"},
					},
				},
				{
					GroupVersion: apixv1.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceObjective"},
					},
				},
			},
			wantInferenceObjective:      true,
			wantInferenceModelRewrite:   false,
			wantInferenceObjectiveGV:    inferenceObjectiveV1GV,
			wantInferenceModelRewriteGV: schema.GroupVersion{},
			wantV1InferenceObjective:    true,
			wantSecondaryObjectiveGV:    inferenceAPIGV,
		},
		{
			name: "v1 group present without InferenceObjective kind",
			apiResourceLists: []*metav1.APIResourceList{
				{
					GroupVersion: v1alpha2.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceObjective"},
					},
				},
				{
					GroupVersion: apixv1.GroupVersion.String(),
					APIResources: []metav1.APIResource{
						{Kind: "InferenceModelRewrite"},
					},
				},
			},
			wantInferenceObjective:      true,
			wantInferenceModelRewrite:   false,
			wantInferenceObjectiveGV:    inferenceAPIGV,
			wantInferenceModelRewriteGV: schema.GroupVersion{},
			wantV1InferenceObjective:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeDiscovery := &fake.FakeDiscovery{
				Fake: &k8stesting.Fake{},
			}
			fakeDiscovery.Resources = tt.apiResourceLists

			cc := &ControllerConfig{}
			if err := cc.populateWithDiscovery(fakeDiscovery); err != nil {
				t.Fatalf("populateWithDiscovery() error = %v", err)
			}

			if cc.hasInferenceObjective != tt.wantInferenceObjective {
				t.Errorf("populateWithDiscovery() hasInferenceObjective = %v, want %v", cc.hasInferenceObjective, tt.wantInferenceObjective)
			}
			if cc.InferenceObjectiveGV != tt.wantInferenceObjectiveGV {
				t.Errorf("populateWithDiscovery() InferenceObjectiveGV = %v, want %v", cc.InferenceObjectiveGV, tt.wantInferenceObjectiveGV)
			}
			if cc.hasInferenceModelRewrites != tt.wantInferenceModelRewrite {
				t.Errorf("populateWithDiscovery() hasInferenceModelRewrites = %v, want %v", cc.hasInferenceModelRewrites, tt.wantInferenceModelRewrite)
			}
			if cc.InferenceModelRewriteGV != tt.wantInferenceModelRewriteGV {
				t.Errorf("populateWithDiscovery() InferenceModelRewriteGV = %v, want %v", cc.InferenceModelRewriteGV, tt.wantInferenceModelRewriteGV)
			}
			if cc.hasV1InferenceObjective != tt.wantV1InferenceObjective {
				t.Errorf("populateWithDiscovery() hasV1InferenceObjective = %v, want %v", cc.hasV1InferenceObjective, tt.wantV1InferenceObjective)
			}
			if cc.SecondaryObjectiveGV != tt.wantSecondaryObjectiveGV {
				t.Errorf("populateWithDiscovery() SecondaryObjectiveGV = %v, want %v", cc.SecondaryObjectiveGV, tt.wantSecondaryObjectiveGV)
			}
		})
	}
}

func TestNewDefaultControllerConfigStaysV1Alpha2Staged(t *testing.T) {
	cfg := NewDefaultControllerConfig()
	if cfg.InferenceObjectiveGV != inferenceAPIGV {
		t.Errorf("default InferenceObjectiveGV = %v, want staged %v", cfg.InferenceObjectiveGV, inferenceAPIGV)
	}
	if cfg.hasV1InferenceObjective {
		t.Error("default hasV1InferenceObjective = true, want false until serving PR")
	}
	if cfg.SecondaryObjectiveGV != (schema.GroupVersion{}) {
		t.Errorf("default SecondaryObjectiveGV = %v, want empty", cfg.SecondaryObjectiveGV)
	}
}

func TestPopulateControllerConfig_Disable(t *testing.T) {
	c := NewControllerConfig(false)
	err := c.PopulateControllerConfig(nil)
	if err != nil {
		t.Errorf("expected nil error, got %v", err)
	}
}

const (
	objectiveV1Path       = "/apis/llm-d.ai/v1"
	objectiveV1Alpha2Path = "/apis/llm-d.ai/v1alpha2"
)

// discoveryServer answers the requests to each path with its statuses in order,
// then repeats the last one. 200 serves both kinds and unlisted paths are 404.
func discoveryServer(t *testing.T, statuses map[string][]int) *rest.Config {
	t.Helper()
	requests := make(map[string]*atomic.Int32, len(statuses))
	for path := range statuses {
		requests[path] = &atomic.Int32{}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replies, ok := statuses[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		n := int(requests[r.URL.Path].Add(1))
		switch status := replies[min(n, len(replies))-1]; status {
		case http.StatusOK:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","resources":[{"kind":"InferenceObjective"},{"kind":"InferenceModelRewrite"}]}`))
		default:
			http.Error(w, http.StatusText(status), status)
		}
	}))
	t.Cleanup(server.Close)
	return &rest.Config{Host: server.URL}
}

func TestPopulateControllerConfig_AbsentCRDs(t *testing.T) {
	tests := []struct {
		name     string
		statuses map[string][]int
		wantGV   schema.GroupVersion
	}{
		{name: "nothing_served"},
		{name: "only_v1alpha2_served", statuses: map[string][]int{objectiveV1Alpha2Path: {http.StatusOK}}, wantGV: inferenceAPIGV},
		{name: "only_v1_served", statuses: map[string][]int{objectiveV1Path: {http.StatusOK}}, wantGV: inferenceObjectiveV1GV},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cc := NewControllerConfig(true)
			if err := cc.PopulateControllerConfig(discoveryServer(t, tt.statuses)); err != nil {
				t.Fatalf("PopulateControllerConfig() error = %v", err)
			}
			if cc.InferenceObjectiveGV != tt.wantGV {
				t.Errorf("InferenceObjectiveGV = %v, want %v", cc.InferenceObjectiveGV, tt.wantGV)
			}
			if !cc.SecondaryObjectiveGV.Empty() {
				t.Errorf("SecondaryObjectiveGV = %v, want empty", cc.SecondaryObjectiveGV)
			}
		})
	}
}

func TestPopulateControllerConfig_DiscoveryError(t *testing.T) {
	const unavailable = http.StatusServiceUnavailable
	tests := []struct {
		name     string
		statuses map[string][]int
		wantGV   schema.GroupVersion
		wantKind func(error) bool
	}{
		{name: "all_lookups_unavailable", statuses: map[string][]int{objectiveV1Path: {unavailable}, objectiveV1Alpha2Path: {unavailable}}, wantGV: inferenceObjectiveV1GV, wantKind: apierrors.IsServiceUnavailable},
		{name: "v1_unavailable_v1alpha2_served", statuses: map[string][]int{objectiveV1Path: {unavailable}, objectiveV1Alpha2Path: {http.StatusOK}}, wantGV: inferenceObjectiveV1GV, wantKind: apierrors.IsServiceUnavailable},
		{name: "v1_served_v1alpha2_unavailable", statuses: map[string][]int{objectiveV1Path: {http.StatusOK}, objectiveV1Alpha2Path: {unavailable}}, wantGV: inferenceAPIGV, wantKind: apierrors.IsServiceUnavailable},
		{name: "v1_served_first_v1alpha2_lookup_unavailable", statuses: map[string][]int{objectiveV1Path: {http.StatusOK}, objectiveV1Alpha2Path: {unavailable, http.StatusOK}}, wantGV: inferenceAPIGV, wantKind: apierrors.IsServiceUnavailable},
		{name: "v1_served_second_v1alpha2_lookup_unavailable", statuses: map[string][]int{objectiveV1Path: {http.StatusOK}, objectiveV1Alpha2Path: {http.StatusOK, unavailable}}, wantGV: inferenceAPIGV, wantKind: apierrors.IsServiceUnavailable},
		{name: "v1alpha2_unavailable_v1_absent", statuses: map[string][]int{objectiveV1Alpha2Path: {unavailable}}, wantGV: inferenceAPIGV, wantKind: apierrors.IsServiceUnavailable},
		{name: "forbidden", statuses: map[string][]int{objectiveV1Path: {http.StatusForbidden}}, wantGV: inferenceObjectiveV1GV, wantKind: apierrors.IsForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cc := NewControllerConfig(true)
			err := cc.PopulateControllerConfig(discoveryServer(t, tt.statuses))
			if err == nil {
				t.Fatal("PopulateControllerConfig() error = nil, want error")
			}
			if !tt.wantKind(err) {
				t.Errorf("PopulateControllerConfig() error kind = %v (%v)", apierrors.ReasonForError(err), err)
			}
			// The colon keeps llm-d.ai/v1 from matching llm-d.ai/v1alpha2.
			if want := tt.wantGV.String() + ":"; !strings.Contains(err.Error(), want) {
				t.Errorf("PopulateControllerConfig() error = %q, want it to contain %q", err, want)
			}
		})
	}
}
