package kvevents_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d/llm-d-router/pkg/kvcache"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
)

func blockTokens(start int) []uint32 {
	t := make([]uint32, 16)
	for i := range t {
		t[i] = uint32(start + i)
	}
	return t
}

// pod-b stores one block. Then pod-a stores a block with the same engine hash.
// pod-b still holds its block, so its score must stay 1. Then pod-b removes its
// own block, and its score must be 0. Events go through the vLLM adapter and the
// Pool as in pull mode: the topic has no pod, SourceEndpoint is the dialed pod.
func TestForeignEngineHash(t *testing.T) {
	const hash = uint64(0xB10C)
	stored := func(tok []uint32) map[string]any {
		return map[string]any{"type": "BlockStored", "block_hashes": []uint64{hash}, "parent_block_hash": nil,
			"token_ids": tok, "block_size": 16, "lora_id": nil, "medium": "GPU", "lora_name": nil,
			"group_idx": 0, "kv_cache_spec_kind": "full_attention"}
	}
	removed := map[string]any{"type": "BlockRemoved", "block_hashes": []uint64{hash}, "medium": "GPU", "group_idx": 0}

	backends := []struct {
		name string
		cfg  func(*testing.T) *kvblock.IndexConfig
	}{
		{"in-memory", func(*testing.T) *kvblock.IndexConfig { return kvblock.DefaultIndexConfig() }},
		{"cost-aware", func(*testing.T) *kvblock.IndexConfig {
			return &kvblock.IndexConfig{CostAwareMemoryConfig: kvblock.DefaultCostAwareMemoryIndexConfig()}
		}},
		{"redis", func(t *testing.T) *kvblock.IndexConfig {
			return &kvblock.IndexConfig{RedisConfig: &kvblock.RedisIndexConfig{Address: miniredis.RunT(t).Addr()}}
		}},
	}
	frames := []struct {
		name string
		from []uint32 // tokens of pod-a's block; nil: pod-a sends nothing
	}{
		{"control: pod-a sends nothing", nil},
		{"pod-a: same tokens", blockTokens(100)},
		{"pod-a: other tokens", blockTokens(9000)},
	}

	fmt.Println("\nexpected: pod-b score 1 before, 1 after pod-a stores, 0 after pod-b removes its own block")
	for _, b := range backends {
		for _, f := range frames {
			t.Run(b.name+"/"+f.name, func(t *testing.T) {
				ctx := context.Background()
				tp, err := kvblock.NewChunkedTokenDatabase(&kvblock.TokenProcessorConfig{BlockSizeTokens: 16, HashSeed: "test"})
				require.NoError(t, err)
				cfg, err := kvcache.NewDefaultConfig()
				require.NoError(t, err)
				cfg.KVBlockIndexConfig = b.cfg(t)
				indexer, err := kvcache.NewKVCacheIndexer(ctx, cfg, tp)
				require.NoError(t, err)
				poolCfg := kvevents.DefaultConfig()
				poolCfg.Concurrency = 1
				pool, err := kvevents.NewPool(poolCfg, indexer.KVBlockIndex(), tp, engineadapter.NewVLLMAdapter())
				require.NoError(t, err)
				t.Cleanup(func() { pool.Shutdown(ctx) })

				send := func(pod string, ev map[string]any) {
					payload, err := msgpack.Marshal([]any{1234567890.0, []map[string]any{ev}, nil})
					require.NoError(t, err)
					pool.ProcessRawMessageForTest(ctx, &kvevents.RawMessage{Topic: "kv@test-model", SourceEndpoint: pod, Payload: payload})
				}
				score := func() float64 {
					keys, err := tp.TokensToKVBlockKeys(kvblock.EmptyBlockHash, blockTokens(100), "test-model", nil)
					require.NoError(t, err)
					matches, err := indexer.MatchBlockKeys(ctx, keys, nil)
					require.NoError(t, err)
					return matches["pod-b"].WeightedScore
				}

				send("pod-b", stored(blockTokens(100)))
				before := score()
				if f.from != nil {
					send("pod-a", stored(f.from))
				}
				mid := score()
				send("pod-b", removed)
				after := score()
				fmt.Printf("%-11s %-30s pod-b score: before=%v after-store=%v after-removal=%v\n", b.name, f.name, before, mid, after)
				require.Equal(t, 1.0, before)
				require.Equal(t, 1.0, mid, "pod-b lost its entry when pod-a stored")
				require.Equal(t, 0.0, after, "pod-b still scores for a block it removed")
			})
		}
	}
}
