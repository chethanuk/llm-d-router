package engine

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/composite"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/utilization"
)

// probeBuild goes through both real factories: raw JSON, utilization child, composite.
func probeBuild(t *testing.T, params string) (alone, comp fwkfc.SaturationDetector, err error) {
	h := fwkplugin.NewEppHandle(t.Context(), nil)
	p, err := utilization.UtilizationDetectorFactory("u", fwkplugin.StrictDecoder([]byte(params)), h)
	if err != nil {
		return nil, nil, err
	}
	h.AddPlugin("u", p)
	c, err := composite.MaxSaturationDetectorFactory("m", fwkplugin.StrictDecoder([]byte(`{"detectors":["u"]}`)), h)
	if err != nil {
		return nil, nil, err
	}
	return p.(fwkfc.SaturationDetector), c.(fwkfc.SaturationDetector), nil
}

func TestProbe(t *testing.T) {
	edge := time.Duration(math.MaxInt64) - 300*time.Millisecond // largest that fits with 50ms+250ms
	for _, params := range []string{
		`{}`, `{"metricsStalenessThreshold":"0s"}`, `{"metricsStalenessThreshold":"-5s"}`,
		`{"metricsStalenessThreshold":"1ns"}`, `{"metricsStalenessThreshold":"5s"}`, `{"metricsStalenessThreshold":"24h"}`,
		fmt.Sprintf(`{"metricsStalenessThreshold":%q}`, edge.String()),
		fmt.Sprintf(`{"metricsStalenessThreshold":%q}`, (edge + 1).String()),
		`{"metricsStalenessThreshold":"2562047h47m16.854775807s"}`,
		`{"metricsStalenessThreshold":"3000000h"}`,
	} {
		a, c, err := probeBuild(t, params)
		if err != nil {
			t.Logf("PROBE params=%s err=%v", params, err)
			continue
		}
		ga := deriveEvictionConfirmationGrace(a, 50*time.Millisecond, 2*time.Second)
		gc := deriveEvictionConfirmationGrace(c, 50*time.Millisecond, 2*time.Second)
		t.Logf("PROBE params=%s alone=%d(%v) composite=%d(%v)", params, int64(ga), ga, int64(gc), gc)
	}
	_, c, err := probeBuild(t, `{}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []time.Duration{0, -5 * time.Second, time.Duration(math.MaxInt64)} {
		t.Logf("PROBE flag=%v composite=%v nil=%v", f,
			deriveEvictionConfirmationGrace(c, 50*time.Millisecond, f),
			deriveEvictionConfirmationGrace(nil, 50*time.Millisecond, f))
	}
}

func TestProbeConcurrent(t *testing.T) {
	_, c, err := probeBuild(t, `{"metricsStalenessThreshold":"5s"}`)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				c.Saturation(ctx, nil)
				if g := deriveEvictionConfirmationGrace(c, 50*time.Millisecond, 2*time.Second); g <= 0 {
					t.Error(g)
				}
			}
		}()
	}
	wg.Wait()
}
