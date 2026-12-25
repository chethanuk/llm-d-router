package disaggregatedsetrollout

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func breakConfigs() []Config {
	mk := func(s *TrafficSplit) Config {
		c := validConfig()
		c.RevisionGating.Mode = GatingModeMaxRole
		c.RevisionGating.TrafficSplit = s
		return c
	}
	return []Config{
		mk(nil),
		mk(&TrafficSplit{LabelKey: testClassLabel, Percent: map[string]float64{"canary": 5}}),
		mk(&TrafficSplit{LabelKey: testClassLabel, Percent: map[string]float64{"canary": 40}, TakeOver: true}),
		mk(&TrafficSplit{LabelKey: testClassLabel, Routes: []TrafficRoute{{Values: []string{"team-a"}}}}),
		mk(&TrafficSplit{LabelKey: testClassLabel, Routes: []TrafficRoute{{To: "canary", Values: []string{"team-a"}}}}),
		mk(&TrafficSplit{LabelKey: "absent-label", Percent: map[string]float64{"canary": 100}}),
		mk(&TrafficSplit{LabelKey: testClassLabel}),
		mk(nil),
	}
}

func dumpDist(s *Screener) string {
	d := s.distributionSnapshot()
	capped := map[string]bool{}
	for k := range d.capped {
		capped[k] = true
	}
	b, _ := json.Marshal([]any{d.shares, d.podShares, capped, d.capped == nil, d.routeShares, d.split, d.roleCounts, d.missingRoles, d.needsCoordination, d.generation})
	return string(b)
}

// Differential: print every routing field for each (start, reload, pod state); diff base and head.
func TestBreakDump(t *testing.T) {
	cfgs := breakConfigs()
	for i, start := range cfgs {
		if err := start.Validate(); err != nil {
			fmt.Printf("DUMP start %d invalid %v\n", i, err)
			continue
		}
		for j, next := range cfgs {
			s := newTestScreener(start)
			step := func(name string) {
				headers := map[string]string{DefaultFairnessHeaderForBreak: "team-a"}
				empty := 0
				for range 50 {
					if len(s.Screen(context.Background(), &fwksched.InferenceRequest{Headers: headers}, splitCandidates(2, 2))) == 0 {
						empty++
					}
				}
				fmt.Printf("DUMP %d>%d %s routedEmpty=%t %s\n", i, j, name, empty == 50, dumpDist(s))
			}
			reload := func(c Config) bool {
				apply, err := s.PrepareReconfigure(reconfigureParams(t, c))
				if err != nil {
					fmt.Printf("DUMP %d>%d reload err %v\n", i, j, err)
					return false
				}
				apply()
				return true
			}
			step("nopods")
			reload(next)
			step("reload-before-pods")
			reload(start)
			seedSplitPods(t, s, 2, 1)
			step("seeded")
			reload(next)
			step("reloaded")
			odd := classPod("odd", "canary-rev", "prefill", "aaa")
			seedPods(t, s, odd)
			step("disagreeing-class")
			bare := readyPod("bare", "third-rev", "prefill")
			seedPods(t, s, bare, readyPod("bare2", "third-rev", "decode"))
			step("unclassed")
			un := classPod("s-prefill-0", "stable-rev", "prefill", "stable")
			un.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
			seedPods(t, s, un)
			step("unready")
			for key := range s.pods {
				s.removePod(types.NamespacedName{Namespace: key.Namespace, Name: key.Name})
			}
			step("drained")
		}
	}
}

func TestBreakConcurrentReload(t *testing.T) {
	cfgs := breakConfigs()
	s := newTestScreener(cfgs[0])
	seedSplitPods(t, s, 4, 2)
	var applies []func()
	for _, c := range cfgs {
		apply, err := s.PrepareReconfigure(reconfigureParams(t, c))
		if err != nil {
			continue
		}
		applies = append(applies, apply)
	}
	cands := splitCandidates(4, 2)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 3000 {
			applies[i%len(applies)]()
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 1000 {
			key := types.NamespacedName{Namespace: testNS, Name: fmt.Sprintf("x-%d", i%3)}
			s.removePod(key)
			s.mu.Lock()
			s.pods[key] = podInfo{revision: "canary-rev", role: "prefill", labels: map[string]string{testClassLabel: "canary"}, ready: true}
			s.rebuildDistributionLocked()
			s.mu.Unlock()
		}
	}()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2000 {
				s.Screen(context.Background(), &fwksched.InferenceRequest{Headers: map[string]string{"x-llm-d-inference-fairness-id": "team-a"}}, cands)
			}
		}()
	}
	wg.Wait()
	t.Logf("applies=%d", len(applies))
}

const DefaultFairnessHeaderForBreak = "x-llm-d-inference-fairness-id"
