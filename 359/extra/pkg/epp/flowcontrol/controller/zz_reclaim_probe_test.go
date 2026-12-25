package controller

import (
	"math"
	"testing"
	"time"
)

func TestProbeNegativeGraceNotRevalidated(t *testing.T) {
	c, err := NewConfig()
	if err != nil {
		t.Fatal(err)
	}
	c.EvictionConfirmationGrace = time.Duration(math.MinInt64 + 1)
	t.Logf("PROBE validate(negative)=%v", c.validate())
}
