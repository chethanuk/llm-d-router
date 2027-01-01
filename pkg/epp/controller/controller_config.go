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
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	apixv1 "github.com/llm-d/llm-d-router/apix/v1"
	"github.com/llm-d/llm-d-router/apix/v1alpha2"
)

// HAPopulateNonLeaderDatastoreFeatureGate runs the datastore reconcilers on
// non-leader replicas so their datastore stays populated. Non-leaders still fail
// their readiness/ext_proc health check (they are not advertised); this only lets
// a request that reaches a standby be routed instead of returning 503. Enabled by
// default; disable via the featureGates config with "haPopulateNonLeaderDatastore=false".
const HAPopulateNonLeaderDatastoreFeatureGate = "haPopulateNonLeaderDatastore"

var (
	inferenceAPIGV           = schema.GroupVersion{Group: v1alpha2.GroupVersion.Group, Version: v1alpha2.GroupVersion.Version}
	inferenceObjectiveV1GV   = schema.GroupVersion{Group: apixv1.GroupVersion.Group, Version: apixv1.GroupVersion.Version}
	supportedObjectiveAPIGVs = []schema.GroupVersion{
		inferenceObjectiveV1GV,
		inferenceAPIGV,
	}
)

type ControllerConfig struct {
	startCrdReconcilers       bool
	hasInferenceObjective     bool
	hasInferenceModelRewrites bool
	InferenceObjectiveGV      schema.GroupVersion
	InferenceModelRewriteGV   schema.GroupVersion
	// hasV1InferenceObjective reports whether llm-d.ai/v1 is the served
	// primary for InferenceObjective. The v1 source and the pool-label
	// requeue watch are set up only then.
	hasV1InferenceObjective bool
	// SecondaryObjectiveGV is the other llm-d.ai InferenceObjective version
	// when served alongside the primary, else empty. Dual serving without
	// apiserver conversion prunes cross-version fields; operators must
	// migrate instead of dual-writing one object.
	SecondaryObjectiveGV       schema.GroupVersion
	PopulateNonLeaderDatastore bool
}

func NewControllerConfig(startCrdReconcilers bool) ControllerConfig {
	return ControllerConfig{
		startCrdReconcilers: startCrdReconcilers,
	}
}

// NewDefaultControllerConfig returns a ControllerConfig with CRD reconcilers
// enabled for the v1alpha2 group version.
func NewDefaultControllerConfig() ControllerConfig {
	return ControllerConfig{
		startCrdReconcilers:       true,
		hasInferenceObjective:     true,
		hasInferenceModelRewrites: true,
		InferenceObjectiveGV:      inferenceAPIGV,
		InferenceModelRewriteGV:   inferenceAPIGV,
	}
}

func (cc *ControllerConfig) PopulateControllerConfig(cfg *rest.Config) error {
	if !cc.startCrdReconcilers {
		return nil
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return err
	}
	return cc.populateWithDiscovery(dc)
}

func (cc *ControllerConfig) populateWithDiscovery(dc discovery.DiscoveryInterface) error {
	gv, found, err := findGroupVersion(dc, "InferenceObjective", supportedObjectiveAPIGVs)
	if err != nil {
		return err
	}
	if found {
		cc.hasInferenceObjective = true
		cc.InferenceObjectiveGV = gv
		cc.hasV1InferenceObjective = gv == inferenceObjectiveV1GV
		if gv == inferenceObjectiveV1GV {
			served, err := gvkExists(dc, inferenceAPIGV.WithKind("InferenceObjective"))
			if err != nil {
				return err
			}
			if served {
				cc.SecondaryObjectiveGV = inferenceAPIGV
			}
		}
	}
	served, err := gvkExists(dc, inferenceAPIGV.WithKind("InferenceModelRewrite"))
	if err != nil {
		return err
	}
	if served {
		cc.hasInferenceModelRewrites = true
		cc.InferenceModelRewriteGV = inferenceAPIGV
	}
	return nil
}

func findGroupVersion(dc discovery.DiscoveryInterface, kind string, groupVersions []schema.GroupVersion) (schema.GroupVersion, bool, error) {
	for _, gv := range groupVersions {
		served, err := gvkExists(dc, gv.WithKind(kind))
		if err != nil || served {
			return gv, served, err
		}
	}
	return schema.GroupVersion{}, false, nil
}

// gvkExists treats only a "not found" reply as an absent CRD. Any other failure
// is returned, so that startup does not continue without the reconciler.
func gvkExists(dc discovery.DiscoveryInterface, gvk schema.GroupVersionKind) (bool, error) {
	apiResourceList, err := dc.ServerResourcesForGroupVersion(gvk.GroupVersion().String())
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("discover %s: %w", gvk.GroupVersion(), err)
	}
	for _, r := range apiResourceList.APIResources {
		if r.Kind == gvk.Kind {
			return true, nil
		}
	}
	return false, nil
}
