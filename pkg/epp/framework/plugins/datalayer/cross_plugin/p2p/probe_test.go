package p2p

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/internal/crossreplica"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/p2p/internal/v2pb"
)

const (
	probeKey = fwkdl.StateKey("probe:key")
	probeEP  = "probe/ep"
	probeEP2 = "probe/ep2"
	probeEP3 = "probe/ep3"
)

type probeGate struct {
	entered chan struct{}
	open    chan struct{}
	once    sync.Once
}

func (g *probeGate) wait() {
	g.once.Do(func() { close(g.entered) })
	<-g.open
}

var (
	probeGatesMu sync.Mutex
	probeGates   = map[string]*probeGate{}
	probeDecodes atomic.Int64
)

func setProbeGate(payload string) *probeGate {
	g := &probeGate{entered: make(chan struct{}), open: make(chan struct{})}
	probeGatesMu.Lock()
	probeGates[payload] = g
	probeGatesMu.Unlock()
	return g
}

func clearProbeGates() {
	probeGatesMu.Lock()
	probeGates = map[string]*probeGate{}
	probeGatesMu.Unlock()
}

type probeValue struct{ data string }

func (v *probeValue) Clone() fwkdl.Cloneable     { return &probeValue{data: v.data} }
func (v *probeValue) GobEncode() ([]byte, error) { return []byte(v.data), nil }
func (v *probeValue) GobDecode(data []byte) error {
	probeDecodes.Add(1)
	v.data = string(data)
	probeGatesMu.Lock()
	g := probeGates[v.data]
	probeGatesMu.Unlock()
	if g != nil {
		g.wait()
	}
	return nil
}

func probeRaw(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := crossreplica.EncodeValue(&probeValue{data: data})
	require.NoError(t, err)
	return raw
}

func probeSeqRaw(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := crossreplica.EncodeValue(&probeSeq{probeValue{data: data}})
	require.NoError(t, err)
	return raw
}

func probeSpec() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey: probeKey,
		Read:     func(string) fwkdl.Cloneable { return &probeValue{data: "local"} },
		Aggregate: func(values []any) any {
			parts := make([]string, 0, len(values))
			for _, x := range values {
				if v, ok := x.(*probeValue); ok {
					parts = append(parts, v.data)
				}
			}
			return &probeValue{data: strings.Join(parts, ",")}
		},
	}
}

type probeSeq struct{ probeValue }

func (v *probeSeq) Clone() fwkdl.Cloneable     { return &probeSeq{probeValue{data: v.data}} }
func (v *probeSeq) GobEncode() ([]byte, error) { return []byte(v.data), nil }
func (v *probeSeq) GobDecode(data []byte) error {
	probeDecodes.Add(1)
	v.data = string(data)
	probeGatesMu.Lock()
	g := probeGates[v.data]
	probeGatesMu.Unlock()
	if g != nil {
		g.wait()
	}
	return nil
}
func (v *probeSeq) SequenceBase() uint64                      { return 0 }
func (v *probeSeq) SequenceTip() uint64                       { return 0 }
func (v *probeSeq) ElementSize(uint64) int                    { return 0 }
func (v *probeSeq) AppendElement(dst []byte, _ uint64) []byte { return dst }
func (v *probeSeq) Advance(uint64, [][]byte) (fwkdl.SequencedValue, error) {
	return v, nil
}
func (v *probeSeq) NewSequence(uint64, [][]byte) (fwkdl.SequencedValue, error) {
	return &probeSeq{}, nil
}

func probeSeqSpec() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey: probeKey,
		Read:     func(string) fwkdl.Cloneable { return &probeSeq{probeValue{data: "local"}} },
		Aggregate: func(values []any) any {
			parts := make([]string, 0, len(values))
			for _, x := range values {
				switch v := x.(type) {
				case *probeSeq:
					parts = append(parts, v.data)
				case *probeValue:
					parts = append(parts, v.data)
				}
			}
			return &probeValue{data: strings.Join(parts, ",")}
		},
	}
}

func newProbeSyncer(t *testing.T, spec fwkdl.CrossReplicaSpec, endpoints ...string) *P2PSyncer {
	t.Helper()
	s := newP2PSyncer(t.Context(), "p2p", "dst", "", "", time.Hour, 30*time.Minute)
	for _, ep := range endpoints {
		require.NoError(t, s.Set(t.Context(), spec, ep))
	}
	return s
}

func probeData(s *P2PSyncer, spec fwkdl.CrossReplicaSpec, endpointID string) string {
	got, _, owned := s.PeerSnapshot(spec, endpointID)
	if !owned {
		return ""
	}
	if v, ok := got.(*probeValue); ok {
		return v.data
	}
	return ""
}

func probeV1(s *P2PSyncer, replica string, values map[string][]byte, deleted []string, now time.Time) {
	s.applyEnvelope(probeKey, envelope{Replica: replica, Values: values, Deleted: deleted}, 0, false, now)
}

func probeV2(s *P2PSyncer, replica string, values []*v2pb.EndpointValue, deleted []string, now time.Time) {
	s.applySnapshotV2(probeKey, replica, replica, values, deleted, 0, now)
}

func probeSnap(payloads map[string][]byte) []*v2pb.EndpointValue {
	out := make([]*v2pb.EndpointValue, 0, len(payloads))
	for id, raw := range payloads {
		out = append(out, &v2pb.EndpointValue{EndpointId: id, Payload: raw})
	}
	return out
}

// Old message finishing its decode last must not overwrite a newer message
// from the same peer, here one v1 message and one v2 message.
func TestProbeOldMessageFinishesLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSpec()
		s := newProbeSyncer(t, spec, probeEP)
		now := time.Now()
		gate := setProbeGate("old")
		oldDone := make(chan struct{})
		go func() {
			defer close(oldDone)
			probeV1(s, "peer", map[string][]byte{probeEP: probeRaw(t, "old")}, nil, now)
		}()
		<-gate.entered
		newDone := make(chan struct{})
		go func() {
			defer close(newDone)
			probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeRaw(t, "new")}), nil, now)
		}()
		synctest.Wait()
		close(gate.open)
		<-oldDone
		<-newDone
		assert.Equal(t, "new", probeData(s, spec, probeEP), "the older message won")
	})
}

// Delete then Set while a value decodes must drop the pre-delete value.
func TestProbeDeleteThenSetDuringDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSpec()
		s := newProbeSyncer(t, spec, probeEP)
		now := time.Now()
		gate := setProbeGate("old")
		done := make(chan struct{})
		go func() {
			defer close(done)
			probeV1(s, "peer", map[string][]byte{probeEP: probeRaw(t, "old")}, nil, now)
		}()
		<-gate.entered
		_ = s.Delete(t.Context(), probeKey, probeEP)
		require.NoError(t, s.Set(t.Context(), spec, probeEP))
		close(gate.open)
		<-done
		assert.Equal(t, "", probeData(s, spec, probeEP), "pre-delete value restored")
	})
}

// A same-peer delete that arrives after a value must win even when the value
// is still decoding.
func TestProbeSamePeerDeleteDuringDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSeqSpec()
		s := newProbeSyncer(t, spec, probeEP)
		now := time.Now()
		probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeSeqRaw(t, "base")}), nil, now)
		gate := setProbeGate("old")
		valueDone := make(chan struct{})
		go func() {
			defer close(valueDone)
			probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeSeqRaw(t, "old")}), nil, now)
		}()
		<-gate.entered
		deleteDone := make(chan struct{})
		go func() {
			defer close(deleteDone)
			probeV2(s, "peer", nil, []string{probeEP}, now)
		}()
		synctest.Wait()
		close(gate.open)
		<-valueDone
		<-deleteDone
		assert.Equal(t, "", probeData(s, spec, probeEP), "delete applied before the older value committed")
	})
}

// A delete epoch retained for a sequenced key must survive a decode that is in
// flight, so a delete after the value still applies.
func TestProbeDeletedEpochExpiresDuringDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSeqSpec()
		s := newProbeSyncer(t, spec, probeEP)
		now := time.Now()
		active, _ := s.applySequenceBatchV2(probeKey, "peer", "peer", []*v2pb.SequencePage{{
			EndpointId: probeEP, Epoch: 7, Base: 1, Start: 1,
		}}, 0, now)
		require.True(t, active)
		gate := setProbeGate("old")
		valueDone := make(chan struct{})
		go func() {
			defer close(valueDone)
			probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeSeqRaw(t, "old")}), nil, now)
		}()
		<-gate.entered
		deleteDone := make(chan struct{})
		go func() {
			defer close(deleteDone)
			probeV2(s, "peer", nil, []string{probeEP}, now)
		}()
		synctest.Wait()
		s.expire(now.Add(2 * time.Hour))
		close(gate.open)
		<-valueDone
		<-deleteDone
		assert.Equal(t, "", probeData(s, spec, probeEP), "deleted epoch restored")
	})
}

// Two messages with the same value from the same peer must decode it once.
func TestProbeRepeatedDecodeWhileFirstDecodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSpec()
		s := newProbeSyncer(t, spec, probeEP)
		now := time.Now()
		probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeRaw(t, "base")}), nil, now)
		gate := setProbeGate("same")
		probeDecodes.Store(0)
		done1, done2 := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done1)
			probeV1(s, "peer", map[string][]byte{probeEP: probeRaw(t, "same")}, nil, now)
		}()
		<-gate.entered
		go func() {
			defer close(done2)
			probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeRaw(t, "same")}), nil, now)
		}()
		synctest.Wait()
		close(gate.open)
		<-done1
		<-done2
		assert.Equal(t, int64(1), probeDecodes.Load(), "same value decoded twice")
	})
}

// Concurrent decodes at the entry limit cannot leave a sequenced key over it.
func TestProbeSequencedEntryLimitConcurrentDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clearProbeGates()
		t.Cleanup(clearProbeGates)
		spec := probeSeqSpec()
		s := newProbeSyncer(t, spec, probeEP, probeEP2)
		s.maxEntriesPerKey = 1
		now := time.Now()
		gate1, gate2 := setProbeGate("one"), setProbeGate("two")
		done1, done2 := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done1)
			probeV1(s, "p1", map[string][]byte{probeEP: probeSeqRaw(t, "one")}, nil, now)
		}()
		<-gate1.entered
		go func() {
			defer close(done2)
			probeV1(s, "p2", map[string][]byte{probeEP2: probeSeqRaw(t, "two")}, nil, now)
		}()
		<-gate2.entered
		close(gate1.open)
		close(gate2.open)
		<-done1
		<-done2
		s.recvMu.Lock()
		held := len(s.received[probeKey])
		s.recvMu.Unlock()
		assert.LessOrEqual(t, held, 1)
	})
}

// An unchanged last value of a repeated v2 endpoint must win.
func TestProbeRepeatedEndpointSnapshot(t *testing.T) {
	clearProbeGates()
	t.Cleanup(clearProbeGates)
	spec := probeSpec()
	s := newProbeSyncer(t, spec, probeEP)
	now := time.Now()
	probeV2(s, "peer", probeSnap(map[string][]byte{probeEP: probeRaw(t, "stored")}), nil, now)
	values := []*v2pb.EndpointValue{
		{EndpointId: probeEP, Payload: probeRaw(t, "first")},
		{EndpointId: probeEP, Payload: probeRaw(t, "stored")},
	}
	probeV2(s, "peer", values, nil, now)
	assert.Equal(t, "stored", probeData(s, spec, probeEP), "last value did not win")
}

// Allocation counts for messages that peers send all the time.
func TestProbeAllocations(t *testing.T) {
	clearProbeGates()
	t.Cleanup(clearProbeGates)
	spec := probeSpec()
	s := newProbeSyncer(t, spec, probeEP)
	now := time.Now()
	raw := probeRaw(t, "stored")
	probeV1(s, "peer", map[string][]byte{probeEP: raw}, nil, now)
	values := map[string][]byte{probeEP: raw}
	snapshot := []*v2pb.EndpointValue{{EndpointId: probeEP, Payload: raw}}
	for _, tc := range []struct {
		name string
		in   fullMessage
	}{
		{name: "heartbeat"},
		{name: "unchanged_v1", in: fullMessage{values: values}},
		{name: "unchanged_v2", in: fullMessage{snapshot: snapshot}},
		{name: "delete_of_a_value_not_held", in: fullMessage{deleted: []string{probeEP2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.in
			in.key, in.replica, in.now = probeKey, "peer", now
			t.Logf("%s allocs/op = %v", tc.name, testing.AllocsPerRun(100, func() { s.applyMessage(&in) }))
		})
	}
	// Changed message allocations at two endpoint counts.
	for _, n := range []int{1, 100} {
		t.Run("changed_v2/"+string(rune('a'+n)), func(t *testing.T) {
			endpoints := make([]string, n)
			for i := range endpoints {
				endpoints[i] = "probe/ep-" + string(rune('0'+i%10)) + strings.Repeat("x", i/10)
			}
			s2 := newProbeSyncer(t, spec, endpoints...)
			base := map[string][]byte{}
			for _, ep := range endpoints {
				base[ep] = probeRaw(t, "stored")
			}
			probeV2(s2, "peer", probeSnap(base), nil, now)
			changed := map[string][]byte{}
			for _, ep := range endpoints {
				changed[ep] = probeRaw(t, "changed")
			}
			snap := probeSnap(changed)
			t.Logf("changed_v2 n=%d allocs/op = %v", n, testing.AllocsPerRun(10, func() {
				s2.applySnapshotV2(probeKey, "peer", "peer", snap, nil, 0, now)
			}))
		})
	}
}
