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

package p2p

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

func TestSetBatchUnchangedInFlightLoadAllocations(t *testing.T) {
	s := newP2PSyncer(t.Context(), "p2p", "a", "", "", time.Hour, time.Minute)
	loads := newLoads()
	ids := make([]string, 32)
	for i := range ids {
		ids[i] = "vortex/backend-rank-" + strconv.Itoa(i)
		loads.set(ids[i], int64(i+1))
	}
	spec := loads.spec()
	require.Empty(t, s.SetBatch(t.Context(), spec, ids, 0))
	allocs := testing.AllocsPerRun(20, func() {
		if failures := s.SetBatch(t.Context(), spec, ids, 0); len(failures) != 0 {
			t.Error(failures)
		}
	})
	// spec.Read allocates each load. Encoding one allocates several times more.
	require.LessOrEqual(t, allocs, float64(2*len(ids)))
}

func TestSetBatchPublishesChangedInFlightLoad(t *testing.T) {
	sent := attrconcurrency.InFlightLoad{Tokens: 1, Requests: 1, PendingRequests: 1, CompletionsPerSecond: 1, KVGrowthTokens: 1}
	tokens, requests, pending, rate, growth := sent, sent, sent, sent, sent
	tokens.Tokens = 2
	requests.Requests = 2
	pending.PendingRequests = 2
	rate.CompletionsPerSecond = 2
	growth.KVGrowthTokens = 2

	for _, tc := range []struct {
		name            string
		refreshInterval time.Duration
		changed         attrconcurrency.InFlightLoad
	}{
		{name: "tokens_within_refresh", refreshInterval: time.Minute, changed: tokens},
		{name: "requests_within_refresh", refreshInterval: time.Minute, changed: requests},
		{name: "pending_requests_within_refresh", refreshInterval: time.Minute, changed: pending},
		{name: "completion_rate_within_refresh", refreshInterval: time.Minute, changed: rate},
		{name: "kv_growth_within_refresh", refreshInterval: time.Minute, changed: growth},
		{name: "requests_after_refresh", refreshInterval: time.Nanosecond, changed: requests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newReplica(t, "a", time.Hour, tc.refreshInterval)
			b := newReplica(t, "b", time.Hour, tc.refreshInterval)
			mesh(a, b)
			// The contributor changes this load in place between publications.
			live := sent
			spec := a.loads.spec()
			spec.Read = func(string) fwkdl.Cloneable { return &live }
			spec.Aggregate = func(values []any) any {
				if len(values) == 0 {
					return nil
				}
				return values[0]
			}
			// b keeps a peer value only for an endpoint it has published.
			peerSpec := spec
			peerSpec.Read = func(string) fwkdl.Cloneable { return &attrconcurrency.InFlightLoad{} }
			require.NoError(t, b.syncer.Set(t.Context(), peerSpec, testEndpointID))

			publish := func() {
				t.Helper()
				require.NoError(t, a.syncer.Set(t.Context(), spec, testEndpointID))
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					got, _, _ := b.syncer.PeerSnapshot(peerSpec, testEndpointID)
					assert.Equal(c, &live, got)
				}, eventually, tick)
			}
			publish()
			live = tc.changed
			publish()
		})
	}
}
