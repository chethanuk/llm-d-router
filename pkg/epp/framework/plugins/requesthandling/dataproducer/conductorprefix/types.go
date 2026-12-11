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

package conductorprefix

const (
	// PluginType is the unique identifier for the Conductor prefix cache producer plugin.
	PluginType = "conductor-prefix-cache-producer"

	defaultTimeoutMs = 100
	// maxTimeoutMs bounds the per-request query deadline so a misconfigured
	// value cannot stall every request.
	maxTimeoutMs = 1000
)

// Weights per Conductor tier, in the same order as the pkg/kvcache tier defaults: an
// engine-local hit outranks the same prefix in a shared pool or on disk.
const (
	deviceWeight   = 1.0
	cpuLocalWeight = 0.8
	cpuShareWeight = 0.6
	diskWeight     = 0.4
)

// config defines the configuration for the Conductor prefix cache producer.
type config struct {
	// URL is the Conductor HTTP base URL, e.g. http://mooncake-conductor:13333.
	URL string `json:"url"`
	// BlockSizeTokens is the KV block size the engines registered with Conductor.
	BlockSizeTokens int `json:"blockSizeTokens"`
	// Model is the Conductor model name. Empty uses the request's target model.
	Model string `json:"model"`
	// TenantID scopes the query. Empty uses Conductor's default tenant.
	TenantID string `json:"tenantID"`
	// InstanceIDLabel names the endpoint label holding the Conductor
	// instance_id. Empty uses the endpoint's pod name.
	InstanceIDLabel string `json:"instanceIDLabel"`
	// TimeoutMs bounds each Conductor query.
	TimeoutMs int `json:"timeoutMs"`
	// SingleRankFallback lets an endpoint at rank 0 use its instance's only
	// reported rank, for one-rank-per-pod data parallelism where each engine
	// registers its global dp_rank. Enable only when every pod has one port.
	SingleRankFallback bool `json:"singleRankFallback"`
}

var defaultConfig = config{TimeoutMs: defaultTimeoutMs}

// queryRequest is the Conductor POST /query body. Conductor rejects unknown
// fields, so optional ones are omitted when empty.
type queryRequest struct {
	Model     string `msgpack:"model"`
	BlockSize int    `msgpack:"block_size"`
	TokenIDs  []byte `msgpack:"token_ids"`
	TenantID  string `msgpack:"tenant_id,omitempty"`
	CacheSalt string `msgpack:"cache_salt,omitempty"`
}

// tierCounts are cumulative prefix tokens: device <= cpuLocal <= cpuShare <= disk.
type tierCounts struct {
	Device   int `msgpack:"device"`
	CPULocal int `msgpack:"cpu_local"`
	CPUShare int `msgpack:"cpu_share"`
	Disk     int `msgpack:"disk"`
}

type instanceHit struct {
	// RankMatches is keyed by decimal DP rank.
	RankMatches map[string]tierCounts `msgpack:"rank_matches"`
}

type queryResponse struct {
	Instances map[string]instanceHit `msgpack:"instances"`
}

// clamp makes counts non-negative, cumulative and no longer than the prompt,
// so a misbehaving indexer cannot push the score past a full match.
func (c tierCounts) clamp(promptTokens int) tierCounts {
	limit := func(v, floor int) int {
		return min(max(v, floor), promptTokens)
	}
	c.Device = limit(c.Device, 0)
	c.CPULocal = limit(c.CPULocal, c.Device)
	c.CPUShare = limit(c.CPUShare, c.CPULocal)
	c.Disk = limit(c.Disk, c.CPUShare)
	return c
}

// weightedBlocks converts clamped cumulative counts into tier-weighted matched
// blocks: each tier contributes only the tokens beyond the faster tier.
func (c tierCounts) weightedBlocks(blockSize int) int {
	tokens := deviceWeight*float64(c.Device) +
		cpuLocalWeight*float64(c.CPULocal-c.Device) +
		cpuShareWeight*float64(c.CPUShare-c.CPULocal) +
		diskWeight*float64(c.Disk-c.CPUShare)
	// The epsilon absorbs float error so an exact block count is not floored down.
	return int(tokens/float64(blockSize) + 1e-6)
}
