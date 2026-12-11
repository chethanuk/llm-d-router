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

// Package conductorprefix provides a data producer that asks Mooncake
// Conductor, an external KV cache indexer, how much of the request prefix each
// engine can reuse across device, host and shared tiers. It emits
// PrefixCacheMatchInfo for the prefix-cache-scorer (point its
// prefixMatchInfoProducerName at this producer).
package conductorprefix

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	tokenproducer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
	"github.com/llm-d/llm-d-router/pkg/kvcache"
)

const (
	// produceTimeoutMargin lets the query deadline fire before the director's.
	produceTimeoutMargin = 50 * time.Millisecond
	msgpackContentType   = "application/msgpack"
	// maxResponseBytes caps how much of a Conductor reply is read.
	maxResponseBytes = 8 << 20
	// maxIdleConns keeps connections warm: every scheduled request makes one query.
	maxIdleConns = 64
)

var (
	_ fwkrh.DataProducer         = &dataProducer{}
	_ fwkrh.TimeoutAwareProducer = &dataProducer{}
)

type dataProducer struct {
	typedName plugin.TypedName
	config    config
	queryURL  string
	timeout   time.Duration
	client    *http.Client
	dk        plugin.DataKey
	// Warnings about misconfiguration are logged once, not per request.
	modelSkipOnce   sync.Once
	noInstancesOnce sync.Once
	noMatchOnce     sync.Once
}

// TypedName returns the type and name of the plugin.
func (p *dataProducer) TypedName() plugin.TypedName {
	return p.typedName
}

// Produces returns the data produced by the plugin.
func (p *dataProducer) Produces() map[plugin.DataKey]any {
	return map[plugin.DataKey]any{p.dk: attrprefix.PrefixCacheMatchInfo{}}
}

// Consumes declares the TokenizedRequest dependency and requires exact engine
// token IDs: Conductor recomputes block hashes from them, so the estimate
// backend's pseudo-tokens are rejected at startup.
func (p *dataProducer) Consumes() plugin.DataDependencies {
	return plugin.DataDependencies{
		Required: map[plugin.DataKey]any{
			tokenproducer.TokenizedPromptDataKey: plugin.ConsumedData{
				Type: fwkrequest.TokenizedRequest{},
				Matches: plugin.MatchKeyValues(map[string]string{
					tokenproducer.AttrExactTokens: tokenproducer.ExactTokensTrue,
				}),
			},
		},
	}
}

// ProduceTimeout covers the configured query deadline.
func (p *dataProducer) ProduceTimeout() time.Duration {
	return p.timeout + produceTimeoutMargin
}

func newDataProducer(_ context.Context, name string, cfg config) (*dataProducer, error) {
	base, err := url.Parse(cfg.URL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil ||
		(base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.Fragment != "" {
		// The value is not echoed: it may carry credentials.
		return nil, errors.New("invalid configuration: url must be an http(s) base URL with a host and no user info, path, query or fragment")
	}
	if cfg.BlockSizeTokens <= 0 {
		return nil, fmt.Errorf("invalid configuration: blockSizeTokens must be > 0 (current value: %d)", cfg.BlockSizeTokens)
	}
	if cfg.TimeoutMs <= 0 || cfg.TimeoutMs > maxTimeoutMs {
		return nil, fmt.Errorf("invalid configuration: timeoutMs must be in (0, %d] (current value: %d)", maxTimeoutMs, cfg.TimeoutMs)
	}
	timeout := time.Duration(cfg.TimeoutMs) * time.Millisecond
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = maxIdleConns
	transport.MaxIdleConnsPerHost = maxIdleConns
	return &dataProducer{
		typedName: plugin.TypedName{Type: PluginType, Name: name},
		config:    cfg,
		queryURL:  base.JoinPath("query").String(),
		timeout:   timeout,
		client:    &http.Client{Timeout: timeout, Transport: transport},
		dk:        attrprefix.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName(name),
	}, nil
}

// Produce queries Conductor once for the request's tokens and attaches
// PrefixCacheMatchInfo to every endpoint. On a Conductor failure it returns the
// error and attaches nothing, so the scorer treats every endpoint as a miss.
func (p *dataProducer) Produce(ctx context.Context, request *fwksched.InferenceRequest, pods []fwksched.Endpoint) error {
	if request == nil || request.Body == nil || request.Body.TokenizedRequest == nil {
		return nil
	}
	tokenized := request.Body.TokenizedRequest
	// shortcut: text-only single-prompt requests only; multi-prompt and
	// multimodal need per-prompt queries and MM-aware hashing.
	if len(tokenized.Prompts) != 1 || len(tokenized.Prompts[0].MultiModalFeatures) > 0 {
		return nil
	}
	tokens := tokenized.Prompts[0].TokenIDs
	blockSize := p.config.BlockSizeTokens
	// Full blocks only, like precise-prefix-cache-producer.
	totalBlocks := len(tokens) / blockSize
	if totalBlocks == 0 {
		return nil
	}

	model := p.config.Model
	if model == "" {
		model = request.TargetModel
	} else if request.TargetModel != "" && request.TargetModel != model {
		// shortcut: a different target is a LoRA adapter or alias, and lora_name
		// is not sent yet; querying it as the base model would report false hits.
		p.modelSkipOnce.Do(func() {
			log.FromContext(ctx).V(logutil.DEFAULT).Info("Skipping Conductor query for a target model other than the configured model; this is logged once",
				"configuredModel", model, "targetModel", request.TargetModel)
		})
		return nil
	}
	if model == "" {
		// Conductor rejects an empty model.
		return nil
	}
	resp, err := p.query(ctx, queryRequest{
		Model:     model,
		BlockSize: blockSize,
		TokenIDs:  encodeTokens(tokens),
		TenantID:  p.config.TenantID,
		CacheSalt: tokenized.CacheSalt,
	})
	if err != nil {
		return fmt.Errorf("conductor query failed: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Endpoints of a multi-port pod share one instance ID, and so may pods
	// whose label names a shared instance.
	shared := sharedKeys{instances: make(map[string]int, len(pods)), ranks: make(map[rankKey]int, len(pods))}
	for _, pod := range pods {
		if meta := pod.GetMetadata(); meta != nil {
			id := p.instanceID(meta)
			shared.instances[id]++
			shared.ranks[rankKey{id, meta.RankIndex}]++
		}
	}

	slot := datalayer.NewSlot[*attrprefix.PrefixCacheMatchInfo](p.dk)
	matched := 0
	for _, pod := range pods {
		counts, ok := p.countsFor(pod.GetMetadata(), resp, shared)
		if ok {
			matched++
		}
		// vLLM recomputes the last prompt token, so at most len-1 tokens are
		// reusable (see preciseprefixcache servableBlockKeys).
		counts = counts.clamp(len(tokens) - 1)
		// Cached and confirmed counts come from engine-owned tiers only;
		// cpu_share and disk may be the shared pool, which is not on the endpoint.
		// cpu_local is device-or-host, so it is a host-only chain only when
		// device is 0.
		cpuBlocks := 0
		if counts.Device == 0 {
			cpuBlocks = counts.CPULocal / blockSize
		}
		info := attrprefix.NewPrefixCacheMatchInfo(counts.weightedBlocks(blockSize), totalBlocks, blockSize).
			WithCachedBlockCount(counts.CPULocal / blockSize).
			WithCachedBlocksByTier(map[string]int{
				kvcache.GPUTier: counts.Device / blockSize,
				kvcache.CPUTier: cpuBlocks,
			})
		slot.Put(pod, info)
	}
	switch {
	case len(resp.Instances) == 0:
		p.noInstancesOnce.Do(func() {
			log.FromContext(ctx).V(logutil.DEFAULT).Info("Conductor returned no instances; check model, blockSizeTokens and tenantID, or engines are not registered yet. This is logged once",
				"model", model, "blockSizeTokens", blockSize, "tenantID", p.config.TenantID)
		})
	case matched == 0 && len(pods) > 0:
		p.noMatchOnce.Do(func() {
			log.FromContext(ctx).V(logutil.DEFAULT).Info("No candidate endpoint matched a Conductor instance; check instanceIDLabel, dp_rank and the registered model name. This is logged once",
				"model", model, "instances", len(resp.Instances), "endpoints", len(pods))
		})
	}
	return nil
}

func (p *dataProducer) query(ctx context.Context, req queryRequest) (*queryResponse, error) {
	body, err := msgpack.Marshal(&req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.queryURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", msgpackContentType)
	httpResp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(httpResp.Body, 512))
		_, _ = io.Copy(io.Discard, io.LimitReader(httpResp.Body, maxResponseBytes))
		return nil, fmt.Errorf("unexpected status %d: %q", httpResp.StatusCode, msg)
	}
	var out queryResponse
	reply := &io.LimitedReader{R: httpResp.Body, N: maxResponseBytes + 1}
	err = msgpack.NewDecoder(reply).Decode(&out)
	if reply.N <= 0 {
		return nil, fmt.Errorf("response exceeds %d bytes", maxResponseBytes)
	}
	if err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	return &out, nil
}

// encodeTokens packs token IDs as the little-endian int32 binary Conductor
// accepts, avoiding per-element parsing on long prompts.
func encodeTokens(tokens []uint32) []byte {
	out := make([]byte, 4*len(tokens))
	for i, t := range tokens {
		binary.LittleEndian.PutUint32(out[4*i:], t)
	}
	return out
}

type rankKey struct {
	instance string
	rank     int
}

// sharedKeys counts candidate endpoints per instance ID and per instance rank.
type sharedKeys struct {
	instances map[string]int
	ranks     map[rankKey]int
}

// countsFor returns the tier counts Conductor reports for the endpoint's
// instance and data-parallel rank, and false when either is absent or the
// rank is ambiguous because several endpoints resolve to it.
func (p *dataProducer) countsFor(meta *datalayer.EndpointMetadata, resp *queryResponse, shared sharedKeys) (tierCounts, bool) {
	if meta == nil {
		return tierCounts{}, false
	}
	id := p.instanceID(meta)
	if shared.ranks[rankKey{id, meta.RankIndex}] > 1 {
		return tierCounts{}, false
	}
	ranks := resp.Instances[id].RankMatches
	if p.config.SingleRankFallback && !meta.RankByHeader && meta.RankIndex == 0 && len(ranks) == 1 && shared.instances[id] == 1 {
		// A one-rank-per-pod engine registers its global dp_rank, which the
		// datastore does not carry for single-rank pods. Endpoints sharing the
		// instance stay on strict lookup so no port takes another's hit.
		for _, counts := range ranks {
			return counts, true
		}
	}
	counts, ok := ranks[strconv.Itoa(meta.RankIndex)]
	return counts, ok
}

// instanceID returns the Conductor instance_id of the endpoint.
func (p *dataProducer) instanceID(meta *datalayer.EndpointMetadata) string {
	if p.config.InstanceIDLabel != "" {
		return meta.Labels[p.config.InstanceIDLabel]
	}
	return meta.Name
}

// Factory is the factory function for the Conductor prefix cache producer plugin.
func Factory(name string, rawParameters *json.Decoder, handle plugin.Handle) (plugin.Plugin, error) {
	parameters := defaultConfig
	if rawParameters != nil {
		if err := rawParameters.Decode(&parameters); err != nil {
			return nil, fmt.Errorf("failed to unmarshal conductor prefix cache parameters: %w", err)
		}
	}
	if handle == nil {
		return nil, errors.New("plugin handle is required")
	}
	p, err := newDataProducer(handle.Context(), name, parameters)
	if err != nil {
		return nil, err
	}
	log.FromContext(handle.Context()).V(logutil.DEFAULT).Info("Conductor prefix DataProducer initialized", "config", parameters)
	return p, nil
}
