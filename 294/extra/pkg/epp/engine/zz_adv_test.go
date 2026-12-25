package engine

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/go-logr/logr"

	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/composite"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/flowcontrol/saturationdetector/utilization"
)

type advRep struct {
	fakeSaturationDetector
	th time.Duration
}

func (a *advRep) MetricsStalenessThreshold() time.Duration { return a.th }

func advComp(t *testing.T, name string, stages map[string][]string, children ...fwkfc.SaturationDetector) fwkfc.SaturationDetector {
	h := fwkplugin.NewEppHandle(t.Context(), nil)
	names := []string{}
	for i, c := range children {
		n := name + "-c" + string(rune('a'+i))
		h.AddPlugin(n, c)
		names = append(names, n)
	}
	st := map[string][]string{}
	for k, v := range stages {
		st[name+"-c"+k] = v
	}
	p, _ := json.Marshal(map[string]any{"detectors": names, "stages": st})
	pl, err := composite.MaxSaturationDetectorFactory(name, fwkplugin.StrictDecoder(p), h)
	if err != nil {
		t.Fatal(err)
	}
	return pl.(fwkfc.SaturationDetector)
}

func TestAdv(t *testing.T) {
	u := func(d time.Duration) fwkfc.SaturationDetector {
		return utilization.NewDetector("u", utilization.Config{MetricsStalenessThreshold: d}, logr.Discard())
	}
	cp, err := concurrency.ConcurrencyDetectorFactory("conc", nil, fwkplugin.NewEppHandle(t.Context(), nil))
	if err != nil {
		t.Fatal(err)
	}
	conc := cp.(fwkfc.SaturationDetector)
	silent := &fakeSaturationDetector{pluginType: "x"}
	cases := []struct {
		name string
		d    fwkfc.SaturationDetector
	}{
		{"nil", nil},
		{"util0", u(0)}, {"util-neg", u(-time.Second)}, {"util200ms", u(200 * time.Millisecond)}, {"util2s", u(2 * time.Second)}, {"util10s", u(10 * time.Second)}, {"utilMax", u(math.MaxInt64)},
		{"conc", conc}, {"custom", silent}, {"customReporter7s", &advRep{th: 7 * time.Second}},
		{"C(conc)", advComp(t, "a", nil, conc)},
		{"C(conc,conc-fake)", advComp(t, "b", nil, conc, &fakeSaturationDetector{pluginType: concurrency.ConcurrencyDetectorType})},
		{"C(silent)", advComp(t, "c", nil, silent)},
		{"C(util10s)", advComp(t, "d", nil, u(10*time.Second))},
		{"C(conc,silent,util3s,util10s)", advComp(t, "e", nil, conc, silent, u(3*time.Second), u(10*time.Second))},
		{"C(C(C(util10s)),conc)", advComp(t, "f", nil, advComp(t, "g", nil, advComp(t, "h", nil, u(10*time.Second))), conc)},
		{"C(C(conc),C(silent))", advComp(t, "i", nil, advComp(t, "j", nil, conc), advComp(t, "k", nil, silent))},
		{"C(neg,zero)", advComp(t, "l", nil, &advRep{th: -time.Hour}, &advRep{})},
		{"C(neg,4s)", advComp(t, "m", nil, &advRep{th: -time.Hour}, &advRep{th: 4 * time.Second})},
		{"C(util200ms,prefill-only util10s)", advComp(t, "n", map[string][]string{"b": {"prefill"}}, u(200*time.Millisecond), u(10*time.Second))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Logf("RESULT %-36s %v", c.name, deriveEvictionConfirmationGrace(c.d, 50*time.Millisecond, 2*time.Second))
		})
	}
}
