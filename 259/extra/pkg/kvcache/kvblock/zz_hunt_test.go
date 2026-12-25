package kvblock

import "testing"

func TestHuntEmptySize(t *testing.T) {
	_, err := NewCostAwareMemoryIndex(&CostAwareMemoryIndexConfig{})
	t.Logf("err=%v", err)
}
