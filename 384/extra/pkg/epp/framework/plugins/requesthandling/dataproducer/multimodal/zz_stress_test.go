package multimodal

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

// Random overlapping requests, completions, abandons, double completions and pod replacement;
// afterwards no reference may remain and accounting must balance.
func TestProofStress(t *testing.T) {
	p := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 4 * 512}, func() []k8stypes.NamespacedName { return []k8stypes.NamespacedName{{Namespace: "default", Name: "pod-b"}} })
	eps := []scheduling.Endpoint{
		newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"}),
		newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-b"}),
	}
	var mu sync.Mutex
	seen := map[*podCache]bool{}
	note := func() {
		p.mutex.RLock()
		defer p.mutex.RUnlock()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range p.caches {
			seen[c] = true
		}
	}
	var wg sync.WaitGroup
	for i := range 3000 {
		wg.Go(func() {
			id := fmt.Sprintf("r%d", i)
			h := map[string]int{fmt.Sprintf("h%d", rand.Intn(8)): 512, fmt.Sprintf("h%d", rand.Intn(8)): 512}
			r := requestWithHashes(id, h)
			require.NoError(t, p.Produce(context.Background(), r, eps))
			ep := eps[rand.Intn(2)]
			require.NoError(t, p.PreRequest(context.Background(), r, &scheduling.SchedulingResult{PrimaryProfileName: "default", ProfileResults: map[string]*scheduling.ProfileRunResult{"default": {TargetEndpoints: []scheduling.Endpoint{ep, ep}}}}))
			note()
			if i%97 == 0 {
				p.removeStalePods()
			}
			respond := func() {
				switch rand.Intn(6) {
				case 0:
					p.RequestAbandoned(context.Background(), r)
				case 1:
					p.pluginState.Delete(id)
				case 2:
					p.ResponseBody(context.Background(), r, &fwkrh.Response{StartOfStream: true}, nil)
					p.ResponseBody(context.Background(), r, &fwkrh.Response{EndOfStream: true}, nil)
				case 3:
					p.ResponseBody(context.Background(), r, &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseError}, nil)
				default:
					p.ResponseBody(context.Background(), r, &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural}, nil)
				}
			}
			var w2 sync.WaitGroup
			w2.Go(respond)
			w2.Go(respond)
			w2.Wait()
		})
	}
	wg.Wait()
	time.Sleep(500 * time.Millisecond)
	p.mutex.Lock()
	defer p.mutex.Unlock()
	for c := range seen {
		used := 0
		for h, e := range c.entries {
			used += e.item.Size
			require.Empty(t, e.references, h)
			require.NotNil(t, e.freeableElement, h)
			require.True(t, e.keep, h)
		}
		require.Equal(t, used, c.used)
		require.Equal(t, len(c.entries), c.freeable.Len())
	}
	t.Logf("caches checked: %d", len(seen))
}
