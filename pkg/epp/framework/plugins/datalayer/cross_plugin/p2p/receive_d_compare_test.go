package p2p

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/internal/crossreplica"
)

// cmpGateValue blocks decode until activeCmpGate.open closes.
type cmpGateValue struct{ data string }

type cmpGate struct {
	entered chan struct{}
	open    chan struct{}
}

var (
	cmpGateMu     sync.Mutex
	activeCmpGate *cmpGate
)

func cmpSetGate(g *cmpGate) {
	cmpGateMu.Lock()
	activeCmpGate = g
	cmpGateMu.Unlock()
}
func (v *cmpGateValue) Clone() fwkdl.Cloneable     { return &cmpGateValue{data: v.data} }
func (v *cmpGateValue) GobEncode() ([]byte, error) { return []byte(v.data), nil }
func (v *cmpGateValue) GobDecode(data []byte) error {
	v.data = string(data)
	if v.data == "gated" {
		cmpGateMu.Lock()
		g := activeCmpGate
		cmpGateMu.Unlock()
		close(g.entered)
		<-g.open
	}
	if v.data == "err" {
		return errors.New("err")
	}
	return nil
}

func cmpSpec(key fwkdl.StateKey) fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey: key,
		Read:     func(string) fwkdl.Cloneable { return &cmpGateValue{data: "local"} },
		Aggregate: func(vs []any) any {
			parts := make([]string, 0, len(vs))
			for _, v := range vs {
				parts = append(parts, v.(*cmpGateValue).data)
			}
			return &cmpGateValue{data: strings.Join(parts, ",")}
		},
	}
}

func cmpEncode(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := crossreplica.EncodeValue(&cmpGateValue{data: data})
	require.NoError(t, err)
	return raw
}

func cmpNewSyncer(t *testing.T, key fwkdl.StateKey) *P2PSyncer {
	t.Helper()
	s := newP2PSyncer(t.Context(), "p2p", "dst", "", "", time.Hour, time.Hour)
	require.NoError(t, s.Set(t.Context(), cmpSpec(key), "ep"))
	return s
}

func cmpPeer(s *P2PSyncer, key fwkdl.StateKey) string {
	got, _, ok := s.PeerSnapshot(cmpSpec(key), "ep")
	if !ok {
		return ""
	}
	return got.(*cmpGateValue).data
}

// TestCmpTwoPeersOneKeyConcurrent reports whether two peers on one key reach
// their decoder at the same time.
func TestCmpTwoPeersOneKeyConcurrent(t *testing.T) {
	for _, keys := range []int{1, 2} {
		t.Run(func() string {
			if keys == 1 {
				return "same_key"
			}
			return "two_keys"
		}(), func(t *testing.T) {
			keyA := testStateKey
			keyB := testStateKey
			s := cmpNewSyncer(t, keyA)
			if keys == 2 {
				keyB = fwkdl.StateKey("other-key")
				require.NoError(t, s.Set(t.Context(), cmpSpec(keyB), "ep"))
			}
			g1 := &cmpGate{entered: make(chan struct{}), open: make(chan struct{})}
			cmpSetGate(g1)
			done1 := make(chan struct{})
			go func() {
				defer close(done1)
				s.apply(keyA, envelope{Replica: "peer-1", Values: map[string][]byte{"ep": cmpEncode(t, "gated")}}, time.Now())
			}()
			<-g1.entered
			g2 := &cmpGate{entered: make(chan struct{}), open: make(chan struct{})}
			cmpSetGate(g2)
			done2 := make(chan struct{})
			go func() {
				defer close(done2)
				s.apply(keyB, envelope{Replica: "peer-2", Values: map[string][]byte{"ep": cmpEncode(t, "gated")}}, time.Now())
			}()
			concurrent := false
			select {
			case <-g2.entered:
				concurrent = true
			case <-time.After(150 * time.Millisecond):
			}
			close(g1.open)
			<-done1
			<-g2.entered
			close(g2.open)
			<-done2
			t.Logf("keys=%d concurrent=%v", keys, concurrent)
			if keys == 1 {
				assert.False(t, concurrent, "same key must serialize")
			} else {
				assert.True(t, concurrent, "different keys must decode together")
			}
		})
	}
}

// TestCmpDeleteDuringDecode reports whether Delete finishes while a decode holds
// the message and whether it removes the value.
func TestCmpDeleteDuringDecode(t *testing.T) {
	s := cmpNewSyncer(t, testStateKey)
	g := &cmpGate{entered: make(chan struct{}), open: make(chan struct{})}
	cmpSetGate(g)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.apply(testStateKey, envelope{Replica: "peer", Values: map[string][]byte{"ep": cmpEncode(t, "gated")}}, time.Now())
	}()
	<-g.entered
	deleted := make(chan struct{})
	go func() {
		defer close(deleted)
		_ = s.Delete(t.Context(), testStateKey, "ep")
	}()
	finished := false
	select {
	case <-deleted:
		finished = true
	case <-time.After(300 * time.Millisecond):
	}
	close(g.open)
	<-done
	<-deleted
	got := cmpPeer(s, testStateKey)
	t.Logf("Delete finished during decode: %v, peer=%q", finished, got)
	assert.True(t, finished, "Delete must not wait for an unrelated decode")
	assert.Empty(t, got)
}

// TestCmpLockAllKeysUnlockPanic proves registerSpec between lockAllKeys and
// unlockAllKeys leaves a key locked that lockAllKeys did not touch.
func TestCmpLockAllKeysUnlockPanic(t *testing.T) {
	s := cmpNewSyncer(t, testStateKey)
	s.lockAllKeys()
	mu := s.keyLock(fwkdl.StateKey("late"))
	require.NoError(t, s.registerSpec(cmpSpec(fwkdl.StateKey("late")), &cmpGateValue{}))
	assert.NotPanics(t, s.unlockAllKeys)
	// unlockAllKeys locked and unlocked late, leaving mu untouched; locking mu
	// must succeed, and the map entry must still be a key lock.
	assert.True(t, mu.TryLock())
	mu.Unlock()
}
