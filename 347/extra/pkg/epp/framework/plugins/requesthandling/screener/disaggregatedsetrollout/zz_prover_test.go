package disaggregatedsetrollout

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/types"
)

// Deterministic dump of every published distribution field across random pod sets and reloads.
func TestProverDump(t *testing.T) {
	noSplit := validConfig()
	noSplit.RevisionGating.Mode = GatingModeMaxRole
	take := splitConfig(map[string]float64{"canary": 30})
	take.RevisionGating.TrafficSplit.TakeOver = true
	configs := []Config{noSplit, validConfig(), splitConfig(map[string]float64{"canary": 5}), take,
		splitConfig(map[string]float64{"canary": 0}), splitConfig(map[string]float64{"canary": 60, "stable": 40}), splitConfig(map[string]float64{"absent": 10})}
	r := rand.New(rand.NewSource(1))
	reloadErrs := 0
	for n := range 3000 {
		s := newTestScreener(configs[r.Intn(len(configs))])
		dump := func(step int) {
			d := s.distributionSnapshot()
			fmt.Printf("DUMP %d.%d cfg=%t %v %v %v %v %v %v %v %v len=%d\n", n, step, d.split != nil, d.shares, d.podShares, d.capped,
				d.routeShares, d.roleCounts, d.missingRoles, d.needsCoordination, d.classes, len(d.classes))
			if d.split == nil && len(d.classes) != 0 {
				t.Fatal("classes without split")
			}
		}
		dump(0)
		for step := 1; step < 14; step++ {
			switch r.Intn(5) {
			case 0:
				apply, err := s.PrepareReconfigure(reconfigureParams(t, configs[r.Intn(len(configs))]))
				if err != nil {
					reloadErrs++
					continue
				}
				apply()
			case 1:
				s.removePod(types.NamespacedName{Namespace: testNS, Name: fmt.Sprint("p", r.Intn(8))})
			default:
				name := fmt.Sprint("p", r.Intn(8))
				class := []string{"", "stable", "canary", "zzz"}[r.Intn(4)]
				rev := []string{"a", "b", "c"}[r.Intn(3)]
				role := []string{"prefill", "decode", "other"}[r.Intn(3)]
				p := classPod(name, rev, role, class)
				s.mu.Lock()
				s.pods[types.NamespacedName{Namespace: testNS, Name: name}] = podInfo{revision: rev, role: role, labels: p.Labels, ready: r.Intn(4) != 0}
				s.rebuildDistributionLocked()
				s.mu.Unlock()
			}
			dump(step)
		}
	}
	t.Log("reload errors", reloadErrs)
}

func TestProverRace(t *testing.T) {
	noSplit := validConfig()
	noSplit.RevisionGating.Mode = GatingModeMaxRole
	split := splitConfig(map[string]float64{"canary": 5})
	s := newTestScreener(noSplit)
	seedSplitPods(t, s, 4, 2)
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 300 {
			apply, err := s.PrepareReconfigure(reconfigureParams(t, []Config{noSplit, split}[i%2]))
			if err != nil {
				t.Error(err)
				return
			}
			apply()
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 300 {
			seedSplitPods(t, s, 4, 2+i%3)
		}
	}()
	go func() {
		defer wg.Done()
		for range 300 {
			canaryShare(t, s, splitCandidates(4, 2), nil)
		}
	}()
	wg.Wait()
}
