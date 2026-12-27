package p2p

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/internal/crossreplica"
)

const criticKey fwkdl.StateKey = "critic/key"

type criticGate struct {
	entered chan struct{}
	open    chan struct{}
}

var activeCriticGate *criticGate

type criticValue struct{ Data string }

func (v *criticValue) Clone() fwkdl.Cloneable     { return &criticValue{Data: v.Data} }
func (v *criticValue) GobEncode() ([]byte, error) { return []byte(v.Data), nil }
func (v *criticValue) GobDecode(b []byte) error {
	v.Data = string(b)
	if g := activeCriticGate; g != nil && v.Data == "gated" {
		close(g.entered)
		<-g.open
	}
	return nil
}

func criticSpec() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey: criticKey,
		Read:     func(string) fwkdl.Cloneable { return &criticValue{Data: "local"} },
		Aggregate: func(values []any) any {
			return len(values)
		},
	}
}

type criticSeq struct{ criticValue }

func (v *criticSeq) Clone() fwkdl.Cloneable                    { return &criticSeq{criticValue{Data: v.Data}} }
func (v *criticSeq) SequenceBase() uint64                      { return 0 }
func (v *criticSeq) SequenceTip() uint64                       { return 0 }
func (v *criticSeq) ElementSize(uint64) int                    { return 0 }
func (v *criticSeq) AppendElement(dst []byte, _ uint64) []byte { return dst }
func (v *criticSeq) Advance(uint64, [][]byte) (fwkdl.SequencedValue, error) {
	return v, nil
}
func (v *criticSeq) NewSequence(uint64, [][]byte) (fwkdl.SequencedValue, error) {
	return &criticSeq{}, nil
}

func criticSeqSpec() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey:  criticKey,
		Read:      func(string) fwkdl.Cloneable { return &criticSeq{criticValue{Data: "seq-local"}} },
		Aggregate: func(values []any) any { return len(values) },
	}
}

func deleteThenSetCritic(s *P2PSyncer) {
	_ = s.Delete(context.Background(), criticKey, "ep")
	_ = s.Set(context.Background(), criticSeqSpec(), "ep")
}

func encodeCritic(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := crossreplica.EncodeValue(v)
	require.NoError(t, err)
	return raw
}

// TestCriticDeleteDuringDecodeLeavesEmptyReceivedMap checks that a Delete of the
// only endpoint while a peer value decodes leaves no map entry under the key.
func TestCriticDeleteDuringDecodeLeavesEmptyReceivedMap(t *testing.T) {
	{
		s := newP2PSyncer(t.Context(), "p2p", "dst", "", "", time.Hour, time.Hour)
		require.NoError(t, s.Set(t.Context(), criticSpec(), "ep"))
		gate := &criticGate{entered: make(chan struct{}), open: make(chan struct{})}
		activeCriticGate = gate
		defer func() { activeCriticGate = nil }()

		done := make(chan struct{})
		go func() {
			s.apply(criticKey, envelope{Replica: "peer", Values: map[string][]byte{"ep": encodeCritic(t, &criticValue{Data: "gated"})}}, time.Now())
			close(done)
		}()
		<-gate.entered

		deleted := make(chan struct{})
		go func() {
			_ = s.Delete(t.Context(), criticKey, "ep")
			close(deleted)
		}()
		select {
		case <-deleted:
		case <-time.After(100 * time.Millisecond):
		}
		close(gate.open)
		<-done
		<-deleted

		s.recvMu.Lock()
		_, present := s.received[criticKey]
		s.recvMu.Unlock()
		assert.False(t, present, "s.received keeps an empty map for the deleted key")
	}
}

// TestCriticDeleteDuringDecodeOfSequencedKeyLeavesNoRejectedEntry checks the same
// for a sequenced key: no empty map, and no stale record after Delete and Set.
func TestCriticDeleteDuringDecodeOfSequencedKeyLeavesEmptyMap(t *testing.T) {
	{
		s := newP2PSyncer(t.Context(), "p2p", "dst", "", "", time.Hour, time.Hour)
		require.NoError(t, s.Set(t.Context(), criticSeqSpec(), "ep"))
		gate := &criticGate{entered: make(chan struct{}), open: make(chan struct{})}
		activeCriticGate = gate
		defer func() { activeCriticGate = nil }()

		done := make(chan struct{})
		go func() {
			s.apply(criticKey, envelope{Replica: "peer", Values: map[string][]byte{"ep": encodeCritic(t, &criticSeq{criticValue{Data: "gated"}})}}, time.Now())
			close(done)
		}()
		<-gate.entered
		deleted := make(chan struct{})
		go func() {
			deleteThenSetCritic(s)
			close(deleted)
		}()
		select {
		case <-deleted:
		case <-time.After(100 * time.Millisecond):
		}
		close(gate.open)
		<-done
		<-deleted

		s.recvMu.Lock()
		_, present := s.received[criticKey]
		s.recvMu.Unlock()
		assert.False(t, present, "s.received keeps an empty map for the deleted key")
	}
}
