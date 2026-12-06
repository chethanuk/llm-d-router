package kvevents_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d/llm-d-router/pkg/kvcache"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
)

type advEnv struct {
	send  func(pod string, ev map[string]any)
	score func(pod string, tok []uint32) float64
	tiers func(pod string, tok []uint32) []string
	index kvblock.Index
}

const advHash = uint64(0xB10C)

func advStored(tok []uint32, medium string) map[string]any {
	return map[string]any{"type": "BlockStored", "block_hashes": []uint64{advHash}, "parent_block_hash": nil,
		"token_ids": tok, "block_size": 16, "lora_id": nil, "medium": medium, "lora_name": nil,
		"group_idx": 0, "kv_cache_spec_kind": "full_attention"}
}

var advRemoved = map[string]any{"type": "BlockRemoved", "block_hashes": []uint64{advHash}, "medium": "GPU", "group_idx": 0}

var advBackends = []struct {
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

func newAdvEnv(t *testing.T, cfgFn func(*testing.T) *kvblock.IndexConfig) advEnv {
	ctx := context.Background()
	tp, err := kvblock.NewChunkedTokenDatabase(&kvblock.TokenProcessorConfig{BlockSizeTokens: 16, HashSeed: "test"})
	require.NoError(t, err)
	cfg, err := kvcache.NewDefaultConfig()
	require.NoError(t, err)
	cfg.KVBlockIndexConfig = cfgFn(t)
	indexer, err := kvcache.NewKVCacheIndexer(ctx, cfg, tp)
	require.NoError(t, err)
	poolCfg := kvevents.DefaultConfig()
	poolCfg.Concurrency = 1
	pool, err := kvevents.NewPool(poolCfg, indexer.KVBlockIndex(), tp, engineadapter.NewVLLMAdapter())
	require.NoError(t, err)
	t.Cleanup(func() { pool.Shutdown(ctx) })
	keysOf := func(tok []uint32) []kvblock.BlockHash {
		keys, err := tp.TokensToKVBlockKeys(kvblock.EmptyBlockHash, tok, "test-model", nil)
		require.NoError(t, err)
		return keys
	}
	return advEnv{
		index: indexer.KVBlockIndex(),
		send: func(pod string, ev map[string]any) {
			payload, err := msgpack.Marshal([]any{1234567890.0, []map[string]any{ev}, nil})
			require.NoError(t, err)
			pool.ProcessRawMessageForTest(ctx, &kvevents.RawMessage{Topic: "kv@test-model", SourceEndpoint: pod, Payload: payload})
		},
		score: func(pod string, tok []uint32) float64 {
			m, err := indexer.MatchBlockKeys(ctx, keysOf(tok), nil)
			require.NoError(t, err)
			return m[pod].WeightedScore
		},
		tiers: func(pod string, tok []uint32) []string {
			got, err := indexer.KVBlockIndex().Lookup(ctx, keysOf(tok), nil)
			require.NoError(t, err)
			var out []string
			for _, es := range got {
				for _, e := range es {
					if e.PodIdentifier == pod {
						out = append(out, e.DeviceTier)
					}
				}
			}
			return out
		},
	}
}

// (a) honest sharing and collision: removal by one pod keeps the other.
func TestAdv5009_RemovalKeepsOther(t *testing.T) {
	tokB, tokA := blockTokens(100), blockTokens(9000)
	cases := []struct {
		name string
		tokA []uint32
	}{{"honest same tokens", tokB}, {"collision other tokens", tokA}}
	for _, b := range advBackends {
		for _, c := range cases {
			t.Run(b.name+"/"+c.name, func(t *testing.T) {
				e := newAdvEnv(t, b.cfg)
				e.send("pod-b", advStored(tokB, "GPU"))
				e.send("pod-a", advStored(c.tokA, "GPU"))
				e.send("pod-b", advRemoved)
				fmt.Printf("(a) %-10s %-24s after pod-b removes: pod-a=%v pod-b=%v\n", b.name, c.name, e.score("pod-a", c.tokA), e.score("pod-b", tokB))
				require.Equal(t, 1.0, e.score("pod-a", c.tokA), "pod-a lost its entry")
				require.Equal(t, 0.0, e.score("pod-b", tokB))
				e.send("pod-a", advRemoved)
				require.Equal(t, 0.0, e.score("pod-a", c.tokA), "pod-a not removed")
			})
			t.Run(b.name+"/"+c.name+"/pod-a-removes-first", func(t *testing.T) {
				e := newAdvEnv(t, b.cfg)
				e.send("pod-b", advStored(tokB, "GPU"))
				e.send("pod-a", advStored(c.tokA, "GPU"))
				e.send("pod-a", advRemoved)
				require.Equal(t, 1.0, e.score("pod-b", tokB), "pod-b lost its entry on pod-a removal")
				require.Equal(t, 0.0, e.score("pod-a", c.tokA))
				e.send("pod-b", advRemoved)
				require.Equal(t, 0.0, e.score("pod-b", tokB))
			})
		}
	}
}

// (b) token-less CPU store, and a token-bearing CPU store, by pod-b after a collision.
func TestAdv5009_TierStoreAfterCollision(t *testing.T) {
	tokB, tokA := blockTokens(100), blockTokens(9000)
	for _, b := range advBackends {
		for _, withTok := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tokens=%v", b.name, withTok), func(t *testing.T) {
				e := newAdvEnv(t, b.cfg)
				e.send("pod-b", advStored(tokB, "GPU"))
				e.send("pod-a", advStored(tokA, "GPU"))
				tok := []uint32{}
				if withTok {
					tok = tokB
				}
				e.send("pod-b", advStored(tok, "CPU"))
				fmt.Printf("(b) %-10s tokens=%-5v pod-b tiers on B-tokens=%v on A-tokens=%v\n", b.name, withTok, e.tiers("pod-b", tokB), e.tiers("pod-b", tokA))
			})
		}
	}
}

// (c) growth: pod-a sends one hash with N different token sets.
func TestAdv5009_Growth(t *testing.T) {
	for _, b := range advBackends {
		t.Run(b.name, func(t *testing.T) {
			e := newAdvEnv(t, b.cfg)
			ek := kvevents.ModelEngineKey("test-model", advHash)
			for _, n := range []int{1, 10, 100, 1000, 5000} {
				start := time.Now()
				e2 := newAdvEnv(t, b.cfg)
				for i := 0; i < n; i++ {
					e2.send("pod-a", advStored(blockTokens(10000+i*16), "GPU"))
				}
				g, err := e2.index.GetRequestKeys(context.Background(), []kvblock.BlockHash{ek})
				require.NoError(t, err)
				el := time.Since(start)
				e2.send("pod-a", advRemoved)
				g2, _ := e2.index.GetRequestKeys(context.Background(), []kvblock.BlockHash{ek})
				fmt.Printf("(c) %-10s N=%-5d mapped rks=%-5d time=%v after pod-a removal mapped=%d\n", b.name, n, len(g[0]), el, len(g2[0]))
			}
			_ = e
		})
	}
}
