package multimodal

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func brkSend(t *testing.T, p *Producer, e scheduling.Endpoint, id string, items map[string]int) *scheduling.InferenceRequest {
	r := requestWithHashes(id, items)
	require.NoError(t, p.Produce(context.Background(), r, []scheduling.Endpoint{e}))
	require.NoError(t, p.PreRequest(context.Background(), r, schedulingResult(e)))
	return r
}

func brkResp(status string) *fwkrh.Response {
	return &fwkrh.Response{Headers: map[string]string{":status": status}, StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural}
}

func brkEP() scheduling.Endpoint {
	return newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"})
}

// Two open requests share a client-supplied request ID.
func TestBreakDuplicateRequestID(t *testing.T) {
	p, e := newTestProducer(t, nil, nil), brkEP()
	a := brkSend(t, p, e, "same", map[string]int{"img": 1})
	b := brkSend(t, p, e, "same", map[string]int{"img": 1})
	p.ResponseBody(context.Background(), a, brkResp("503"), nil)
	p.ResponseBody(context.Background(), b, brkResp("200"), nil)
	assert.Contains(t, p.cacheSnapshot(), "img", "one of the two succeeded")
}

// PluginState eviction, then a failure of another request.
func TestBreakEvictedStateThenFailure(t *testing.T) {
	p, e := newTestProducer(t, nil, nil), brkEP()
	a := brkSend(t, p, e, "a", map[string]int{"img": 1})
	p.pluginState.Delete(a.RequestID)
	time.Sleep(200 * time.Millisecond)
	b := brkSend(t, p, e, "b", map[string]int{"img": 1})
	p.ResponseBody(context.Background(), b, brkResp("503"), nil)
	assert.Contains(t, p.cacheSnapshot(), "img", "unknown outcome keeps")
}

// Late and repeated completions of one request.
func TestBreakRepeatedCompletions(t *testing.T) {
	p, e := newTestProducer(t, nil, nil), brkEP()
	a := brkSend(t, p, e, "a", map[string]int{"img": 1})
	p.ResponseBody(context.Background(), a, &fwkrh.Response{StartOfStream: true}, nil)
	p.RequestAbandoned(context.Background(), a)
	p.RequestAbandoned(context.Background(), a)
	p.ResponseBody(context.Background(), a, brkResp("503"), nil)
	assert.Contains(t, p.cacheSnapshot(), "img", "success came first")
	f := brkSend(t, p, e, "f", map[string]int{"x": 1})
	p.RequestAbandoned(context.Background(), f)
	p.ResponseBody(context.Background(), f, brkResp("200"), nil)
	assert.NotContains(t, p.cacheSnapshot(), "x")
}

// Random concurrent traffic with pod delete and state eviction, then check accounting.
func TestBreakStress(t *testing.T) {
	p, e := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 6}, nil), brkEP()
	name := k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"}
	var wg sync.WaitGroup
	for i := range 3000 {
		wg.Go(func() {
			ctx := context.Background()
			items := map[string]int{fmt.Sprintf("h%d", rand.Intn(8)): 1 + rand.Intn(3), fmt.Sprintf("h%d", rand.Intn(8)): 1}
			r := requestWithHashes(fmt.Sprintf("r%d", i), items)
			_ = p.Produce(ctx, r, []scheduling.Endpoint{e})
			_ = p.PreRequest(ctx, r, schedulingResult(e))
			switch rand.Intn(7) {
			case 0:
				p.ResponseBody(ctx, r, brkResp("503"), nil)
			case 1:
				p.ResponseBody(ctx, r, brkResp("200"), nil)
			case 2:
				p.ResponseBody(ctx, r, &fwkrh.Response{StartOfStream: true}, nil)
				p.ResponseBody(ctx, r, &fwkrh.Response{EndOfStream: true, TerminationCause: fwkrh.TerminationCauseError}, nil)
			case 3:
				p.RequestAbandoned(ctx, r)
			case 4:
				p.pluginState.Delete(r.RequestID)
			case 5:
				var inner sync.WaitGroup
				inner.Go(func() { p.pluginState.Delete(r.RequestID) })
				inner.Go(func() { p.ResponseBody(ctx, r, brkResp("503"), nil) })
				inner.Go(func() { p.RequestAbandoned(ctx, r) })
				inner.Wait()
			case 6:
				if rand.Intn(20) == 0 {
					_ = p.Extract(ctx, fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: name}, nil)})
				}
				_, _ = p.DumpState()
				p.ResponseBody(ctx, r, brkResp("200"), nil)
			}
		})
	}
	wg.Wait()
	time.Sleep(500 * time.Millisecond)
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	for _, c := range p.caches {
		used := 0
		for h, en := range c.entries {
			used += en.item.Size
			assert.Empty(t, en.references, "pinned %s", h)
			assert.NotNil(t, en.freeableElement, "not reclaimable %s", h)
		}
		assert.Equal(t, used, c.used)
		assert.Equal(t, len(c.entries), c.freeable.Len())
		assert.LessOrEqual(t, c.used, c.capacity)
	}
}
