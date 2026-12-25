package multimodal

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

var probePod = k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"}

func probeSend(t *testing.T, p *Producer, ctx context.Context, id string, hashes map[string]int) *scheduling.InferenceRequest {
	t.Helper()
	ep := newEndpoint(probePod)
	r := requestWithHashes(id, hashes)
	require.NoError(t, p.Produce(ctx, r, []scheduling.Endpoint{ep}))
	require.NoError(t, p.PreRequest(ctx, r, schedulingResult(ep)))
	return r
}

func probeFinish(p *Producer, r *scheduling.InferenceRequest, status string, start bool, cause fwkrh.TerminationCause) {
	p.ResponseBody(context.Background(), r, &fwkrh.Response{
		Headers:     map[string]string{reqcommon.PseudoHeaderStatus: status},
		StartOfStream: start, EndOfStream: true, TerminationCause: cause,
	}, nil)
}

func probeDelete(t *testing.T, p *Producer) {
	require.NoError(t, p.Extract(context.Background(), fwkdl.EndpointEvent{
		Type: fwkdl.EventDelete, Endpoint: fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: probePod}, nil),
	}))
}

// Deleted pod: cache and its entries must be collected with many open streams,
// with a cancellable (liveness-bound) context, for both delete paths.
func TestProbeDeletedCacheCollected(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprint("stale=", stale), func(t *testing.T) {
			var list func() []k8stypes.NamespacedName
			if stale {
				list = func() []k8stypes.NamespacedName { return []k8stypes.NamespacedName{{Name: "other"}} }
			}
			p := newTestProducer(t, nil, list)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var reqs []*scheduling.InferenceRequest
			for i := range 50 {
				reqs = append(reqs, probeSend(t, p, ctx, fmt.Sprint("r", i), map[string]int{"img": 1, fmt.Sprint("x", i): 1}))
			}
			c := p.caches[probePod.String()]
			wc := weak.Make(c)
			we := weak.Make(c.entries["img"])
			c = nil
			if stale {
				p.removeStalePods()
			} else {
				probeDelete(t, p)
			}
			runtime.GC()
			assert.Nil(t, wc.Value(), "cache retained")
			assert.Nil(t, we.Value(), "entry retained")
			for _, r := range reqs {
				probeFinish(p, r, "200", true, fwkrh.TerminationCauseNatural)
			}
			assert.Empty(t, p.caches)
		})
	}
}

func TestProbeRecreateOldStreamEnds(t *testing.T) {
	for _, status := range []string{"200", "503"} {
		for _, gc := range []bool{false, true} {
			t.Run(fmt.Sprint(status, " gc=", gc), func(t *testing.T) {
				p := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 2}, nil)
				old := probeSend(t, p, context.Background(), "old", map[string]int{"img": 1})
				probeSend(t, p, context.Background(), "filler", map[string]int{"big": 2})
				oldPending := probeSend(t, p, context.Background(), "oldpending", map[string]int{"late": 2})
				probeDelete(t, p)
				repl := probeSend(t, p, context.Background(), "new", map[string]int{"img": 1})
				if gc {
					runtime.GC()
				}
				probeFinish(p, old, status, true, fwkrh.TerminationCauseNatural)
				probeFinish(p, oldPending, status, true, fwkrh.TerminationCauseNatural)
				c := p.caches[probePod.String()]
				assert.Equal(t, []string{"img"}, c.keys())
				assert.Len(t, c.entries["img"].references, 1)
				assert.False(t, c.entries["img"].keep)
				probeFinish(p, repl, "503", true, fwkrh.TerminationCauseNatural)
				assert.Empty(t, c.keys())
				assert.Zero(t, c.used)
			})
		}
	}
}

// The weak pointer must stay valid for a live pod across GCs.
func TestProbeLivePodSurvivesGC(t *testing.T) {
	for _, status := range []string{"200", "503"} {
		t.Run(status, func(t *testing.T) {
			p := newTestProducer(t, nil, func() []k8stypes.NamespacedName { return []k8stypes.NamespacedName{probePod} })
			r := probeSend(t, p, context.Background(), "a", map[string]int{"img": 1})
			for range 10 {
				runtime.GC()
				p.removeStalePods()
			}
			probeFinish(p, r, status, true, fwkrh.TerminationCauseNatural)
			c := p.caches[probePod.String()]
			if status == "200" {
				require.Equal(t, []string{"img"}, c.keys())
				assert.Empty(t, c.entries["img"].references)
				assert.Equal(t, 1, c.freeable.Len())
			} else {
				assert.Empty(t, c.keys())
				assert.Zero(t, c.freeable.Len())
			}
		})
	}
}

// Success records, for both a first-seen (acquired) and an over-capacity (pending) image.
func TestProbeSuccessRecordsPending(t *testing.T) {
	p := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 1}, nil)
	a := probeSend(t, p, context.Background(), "a", map[string]int{"a": 1})
	b := probeSend(t, p, context.Background(), "b", map[string]int{"b": 1})
	runtime.GC()
	probeFinish(p, a, "200", true, fwkrh.TerminationCauseNatural)
	assert.Contains(t, p.cacheSnapshot(), "a")
	probeFinish(p, b, "200", true, fwkrh.TerminationCauseNatural)
	assert.Contains(t, p.cacheSnapshot(), "b")
}

func TestProbeConcurrentMixed(t *testing.T) {
	for iter := range 100 {
		p := newTestProducer(t, nil, nil)
		var reqs []*scheduling.InferenceRequest
		for i := range 16 {
			reqs = append(reqs, probeSend(t, p, context.Background(), fmt.Sprint(i), map[string]int{"img": 1}))
		}
		var wg sync.WaitGroup
		winner := iter % 16
		for i, r := range reqs {
			status := "503"
			if i == winner {
				status = "200"
			}
			wg.Go(func() { probeFinish(p, r, status, true, fwkrh.TerminationCauseNatural) })
			// duplicate completion path races the response path
			wg.Go(func() { p.RequestAbandoned(context.Background(), r) })
		}
		wg.Go(func() { runtime.Gosched(); _ = p.cacheSnapshot() })
		wg.Wait()
		// RequestAbandoned may win the winner's completion, so only invariants hold.
		c := p.caches[probePod.String()]
		if e, ok := c.entries["img"]; ok {
			assert.Empty(t, e.references)
			assert.True(t, e.keep)
			assert.Equal(t, 1, c.used)
		} else {
			assert.Zero(t, c.used)
		}
	}
	for iter := range 200 {
		p := newTestProducer(t, nil, nil)
		a := probeSend(t, p, context.Background(), "a", map[string]int{"img": 1})
		b := probeSend(t, p, context.Background(), "b", map[string]int{"img": 1})
		var wg sync.WaitGroup
		wg.Go(func() { probeFinish(p, a, "200", true, fwkrh.TerminationCauseNatural) })
		wg.Go(func() { probeFinish(p, b, "503", true, fwkrh.TerminationCauseNatural) })
		wg.Wait()
		require.Contains(t, p.cacheSnapshot(), "img", "iter %d", iter)
	}
}

// Deletion, GC and completions racing.
func TestProbeConcurrentDeleteAndFinish(t *testing.T) {
	p := newTestProducer(t, nil, nil)
	var wg sync.WaitGroup
	for i := range 200 {
		r := probeSend(t, p, context.Background(), fmt.Sprint(i), map[string]int{"img": 1})
		wg.Go(func() { probeFinish(p, r, []string{"200", "503"}[i%2], true, fwkrh.TerminationCauseNatural) })
		if i%5 == 0 {
			wg.Go(func() { probeDelete(t, p); runtime.GC() })
		}
	}
	wg.Wait()
}

// Two open requests that share one request ID.
func TestProbeSharedRequestID(t *testing.T) {
	p := newTestProducer(t, nil, nil)
	first := probeSend(t, p, context.Background(), "dup", map[string]int{"one": 1})
	second := probeSend(t, p, context.Background(), "dup", map[string]int{"two": 1})
	probeFinish(p, first, "503", true, fwkrh.TerminationCauseNatural)
	probeFinish(p, second, "200", true, fwkrh.TerminationCauseNatural)
	c := p.caches[probePod.String()]
	for h, e := range c.entries {
		t.Logf("entry=%s refs=%d keep=%v", h, len(e.references), e.keep)
	}
}
