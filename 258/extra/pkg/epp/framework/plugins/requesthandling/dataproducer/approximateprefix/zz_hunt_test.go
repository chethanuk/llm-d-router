package approximateprefix

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func TestHuntFailedRepeat(t *testing.T) {
	disableMinBlockSizeClamp(t)
	syncOn := true
	cfg := defaultConfig
	cfg.SyncCrossReplicaState = &syncOn
	cfg.AutoTune = false
	cfg.BlockSizeTokens = 1
	cfg.LRUCapacityPerServer = 100
	p, err := newDataProducer(context.Background(), ApproxPrefixCachePluginType, cfg, testHandleWithSyncer())
	require.NoError(t, err)
	mk := func(n string) fwksched.Endpoint {
		return fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Name: n, Namespace: "ns"}}, fwkdl.NewMetrics(), fwkdl.NewAttributes())
	}
	d, pf := mk("decode"), mk("prefill")
	id := ServerID(d.GetMetadata().ID)
	reqA, h := dispatchPrompt(p, cfg, d, pf, []uint32{1, 2, 3})
	p.wg.Wait()
	ok := failedResponse(reqA.RequestID)
	ok.Headers = map[string]string{":status": "200"}
	p.ResponseBody(context.Background(), reqA, ok, nil)
	t.Logf("after success: local=%v published=%d", p.indexerInst.MatchLongestPrefix(h[0], []ServerID{id}), len(p.recent.snapshot("ns/decode")))
	reqB, _ := dispatchPrompt(p, cfg, d, pf, []uint32{1, 2, 3})
	p.wg.Wait()
	p.ResponseBody(context.Background(), reqB, failedResponse(reqB.RequestID), nil)
	t.Logf("after failed repeat: local=%v published=%d", p.indexerInst.MatchLongestPrefix(h[0], []ServerID{id}), len(p.recent.snapshot("ns/decode")))
	require.Len(t, p.recent.snapshot("ns/decode"), 1)
}

func TestHuntPeer(t *testing.T) {
	disableMinBlockSizeClamp(t)
	for _, tc := range []struct {
		name  string
		fails bool
	}{{"no repeat", false}, {"failed repeat", true}} {
		t.Run(tc.name, func(t *testing.T) {
			syncOn := true
			cfg := defaultConfig
			cfg.SyncCrossReplicaState = &syncOn
			cfg.AutoTune = false
			cfg.BlockSizeTokens = 1
			cfg.LRUCapacityPerServer = 100
			a, _ := newDataProducer(context.Background(), ApproxPrefixCachePluginType, cfg, testHandleWithSyncer())
			b, _ := newDataProducer(context.Background(), ApproxPrefixCachePluginType, cfg, testHandleWithSyncer())
			mk := func(n string) fwksched.Endpoint {
				return fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Name: n, Namespace: "ns"}}, fwkdl.NewMetrics(), fwkdl.NewAttributes())
			}
			d, pf := mk("decode"), mk("prefill")
			id := ServerID(d.GetMetadata().ID)
			reqA, h := dispatchPrompt(a, cfg, d, pf, []uint32{1, 2, 3})
			a.wg.Wait()
			ok := failedResponse(reqA.RequestID)
			ok.Headers = map[string]string{":status": "200"}
			a.ResponseBody(context.Background(), reqA, ok, nil)
			if tc.fails {
				reqB, _ := dispatchPrompt(a, cfg, d, pf, []uint32{1, 2, 3})
				a.wg.Wait()
				a.ResponseBody(context.Background(), reqB, failedResponse(reqB.RequestID), nil)
			}
			ep := mk("decode")
			ep.Put(b.syncHashDK, &fwkdl.DynamicAttribute{Get: func() fwkdl.Cloneable {
				v, _ := b.CrossReplicaState().Aggregate([]any{b.CrossReplicaState().Read("ns/decode"), a.CrossReplicaState().Read("ns/decode")}).(fwkdl.Cloneable)
				return v
			}})
			b.mergeRemoteHashes([]fwksched.Endpoint{ep})
			t.Logf("%s: replica A match=%v replica B match=%v", tc.name, a.indexerInst.MatchLongestPrefix(h[0], []ServerID{id}), b.indexerInst.MatchLongestPrefix(h[0], []ServerID{id}))
			require.Equal(t, []int{3}, b.indexerInst.MatchLongestPrefix(h[0], []ServerID{id}))
		})
	}
}
