package asyncbroker

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func TestHuntZeroLimitIsNotUnlimited(t *testing.T) {
	mr := miniredis.RunT(t)
	step, err := New(nil, map[string]any{
		"redis_url":    "redis://" + mr.Addr(),
		"wakeup_mode":  "poll",
		"default_tier": "gold",
		"objectives":   map[string]any{"gold": map[string]any{"reserved": "gold-reserved", "overflow": "gold-overflow"}},
		"quota":        map[string]any{"limits": map[string]any{"team-a": 0}},
	})
	if err != nil {
		return // rejecting 0 is also a valid fix
	}
	for i := 0; i < 3; i++ {
		rc, _ := asyncReqCtx(t, `{"model":"test-model"}`, map[string]string{
			defaultModeHeader:   "passthrough",
			defaultTenantHeader: "team-a",
		})
		require.NoError(t, step.Execute(t.Context(), rc))
		require.Equal(t, "gold-overflow", rc.OriginalHeaders.Get("x-llm-d-inference-objective"), "request %d", i)
	}
}
