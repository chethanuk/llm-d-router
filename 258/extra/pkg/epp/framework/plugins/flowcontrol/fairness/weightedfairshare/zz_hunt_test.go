package weightedfairshare

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A's requests carry priority 10 but were queued in band 0 (fallback); B's are priority 0.
func TestHuntFallbackCharge(t *testing.T) {
	p := newPolicy(t, "")
	now := time.Now()
	b := band(queue("a", 0, now, nil), queue("b", 0, now.Add(time.Millisecond), nil))
	served := map[string]int{}
	for range 100 {
		got, err := p.Pick(context.Background(), b)
		require.NoError(t, err)
		id := got.FlowKey().ID
		served[id]++
		prio := 0
		if id == "a" {
			prio = 10
		}
		complete(p, id, prio, 100, 0)
	}
	t.Logf("served=%v vs(a)=%v vs(b)=%v", served, virtualService(p, "a"), virtualService(p, "b"))
	require.InDelta(t, 50, served["a"], 5)
}
