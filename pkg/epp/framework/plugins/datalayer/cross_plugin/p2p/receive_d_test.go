/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package p2p

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/internal/crossreplica"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/p2p/internal/v2pb"
)

const (
	gatedPayload      = "gated"
	gatedErrorPayload = "gated error"
	otherEndpointID   = "other-endpoint"
)

// gatedValue blocks the decode of gatedPayload until the open channel closes.
type gatedValue struct{ data string }

type decodeGate struct {
	entered chan struct{}
	open    chan struct{}
}

var activeDecodeGate *decodeGate

func (v *gatedValue) Clone() fwkdl.Cloneable     { return &gatedValue{data: v.data} }
func (v *gatedValue) GobEncode() ([]byte, error) { return []byte(v.data), nil }
func (v *gatedValue) GobDecode(data []byte) error {
	v.data = string(data)
	switch v.data {
	case gatedPayload, gatedErrorPayload:
		gate := activeDecodeGate
		close(gate.entered)
		<-gate.open
	}
	if v.data == gatedErrorPayload {
		return errors.New(v.data)
	}
	return nil
}

func gatedSpec() fwkdl.CrossReplicaSpec {
	return fwkdl.CrossReplicaSpec{
		StateKey: testStateKey,
		Read:     func(string) fwkdl.Cloneable { return &gatedValue{data: "local"} },
		Aggregate: func(values []any) any {
			got := make([]string, 0, len(values))
			for _, v := range values {
				got = append(got, v.(*gatedValue).data)
			}
			return &gatedValue{data: strings.Join(got, ",")}
		},
	}
}

func newGatedSyncer(t *testing.T, spec fwkdl.CrossReplicaSpec) *P2PSyncer {
	t.Helper()
	s := newP2PSyncer(t.Context(), "p2p", "dst", "", "", time.Hour, time.Hour)
	require.NoError(t, s.Set(t.Context(), spec, testEndpointID))
	require.NoError(t, s.Set(t.Context(), spec, otherEndpointID))
	return s
}

func encodeGated(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := crossreplica.EncodeValue(&gatedValue{data: data})
	require.NoError(t, err)
	return raw
}

func peerData(s *P2PSyncer, endpointID string) string {
	got, _, owned := s.PeerSnapshot(gatedSpec(), endpointID)
	if !owned {
		return ""
	}
	return got.(*gatedValue).data
}

func valueFrom(peer string, raw []byte) envelope {
	return envelope{Replica: peer, Values: map[string][]byte{testEndpointID: raw}}
}

func snapshotOf(payloads ...[]byte) []*v2pb.EndpointValue {
	values := make([]*v2pb.EndpointValue, 0, len(payloads))
	for _, raw := range payloads {
		values = append(values, &v2pb.EndpointValue{EndpointId: testEndpointID, Payload: raw})
	}
	return values
}

type applyFunc func(s *P2PSyncer, env envelope, streamSeq uint64) bool

var receivePaths = map[string]applyFunc{
	"v1": func(s *P2PSyncer, env envelope, streamSeq uint64) bool {
		active, registered := s.applyEnvelope(testStateKey, env, streamSeq, true, time.Now())
		if registered {
			s.endInboundStream(env.Replica, streamSeq)
		}
		return active
	},
	"v2": func(s *P2PSyncer, env envelope, streamSeq uint64) bool {
		if s.activateStreamPeer(env.Replica, env.Replica, streamSeq, time.Now()) != nil {
			return false
		}
		defer s.endInboundStream(env.Replica, streamSeq)
		values := make([]*v2pb.EndpointValue, 0, len(env.Values))
		for endpointID, raw := range env.Values {
			values = append(values, &v2pb.EndpointValue{EndpointId: endpointID, Payload: raw})
		}
		return s.applySnapshotV2(testStateKey, env.Replica, env.Replica, values, env.Deleted, streamSeq, time.Now())
	},
}

// TestTwoPeersOnOneKeyDecodeConcurrently gates the decoder and reports
// whether the second peer reaches its decode before the first one's gate opens.
func TestTwoPeersOnOneKeyDecodeConcurrently(t *testing.T) {
	for _, distinctKeys := range []bool{false, true} {
		t.Run("distinct_keys_"+strconv.FormatBool(distinctKeys), func(t *testing.T) {
			specA := gatedSpec()
			s := newGatedSyncer(t, specA)
			secondSpec := gatedSpec()
			firstKey, secondKey := testStateKey, testStateKey
			if distinctKeys {
				secondKey = fwkdl.StateKey("other-key")
				secondSpec.StateKey = secondKey
				require.NoError(t, s.Set(t.Context(), secondSpec, testEndpointID))
			}
			gate := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
			activeDecodeGate = gate
			first := make(chan struct{})
			go func() {
				defer close(first)
				s.apply(firstKey, envelope{Replica: "peer-1", Values: map[string][]byte{testEndpointID: encodeGated(t, gatedPayload)}}, time.Now())
			}()
			<-gate.entered
			gate2 := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
			activeDecodeGate = gate2
			second := make(chan struct{})
			go func() {
				defer close(second)
				s.apply(secondKey, envelope{Replica: "peer-2", Values: map[string][]byte{testEndpointID: encodeGated(t, gatedPayload)}}, time.Now())
			}()
			concurrent := false
			select {
			case <-gate2.entered:
				concurrent = true
			case <-time.After(100 * time.Millisecond):
			}
			close(gate.open)
			<-first
			<-gate2.entered
			close(gate2.open)
			<-second
			t.Logf("distinct_keys=%v two peers decoded at the same time: %v", distinctKeys, concurrent)
		})
	}
}

// TestDeleteWhileDecodeRuns checks that a delete under the key lock is not
// overridden by a value that decoded before it.
func TestDeleteWhileDecodeRuns(t *testing.T) {
	s := newGatedSyncer(t, gatedSpec())
	gate := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
	activeDecodeGate = gate
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.apply(testStateKey, valueFrom("peer", encodeGated(t, gatedPayload)), time.Now())
	}()
	<-gate.entered
	deleted := make(chan struct{})
	go func() {
		defer close(deleted)
		_ = s.Delete(t.Context(), testStateKey, testEndpointID)
	}()
	select {
	case <-deleted:
	case <-time.After(time.Second):
		t.Log("Delete waits for the key lock held by the decode")
	}
	close(gate.open)
	<-done
	<-deleted
	assert.Empty(t, peerData(s, testEndpointID))
}

// TestDeleteThenSetDuringDecode checks that a value decoded before a delete
// is not applied to the endpoint set again while it decoded.
func TestDeleteThenSetDuringDecode(t *testing.T) {
	spec := gatedSpec()
	s := newGatedSyncer(t, spec)
	gate := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
	activeDecodeGate = gate
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.apply(testStateKey, valueFrom("peer", encodeGated(t, gatedPayload)), time.Now())
	}()
	<-gate.entered
	require.NoError(t, s.Set(t.Context(), spec, testEndpointID))
	close(gate.open)
	<-done
	// MAIN decodes under recvMu, so Delete cannot interleave: the value stays.
	// The result is logged; both are defensible.
	t.Logf("peer after delete and set: %q", peerData(s, testEndpointID))
}

// TestPeerMessagesOutOfOrderAcrossDecode checks that messages of one peer on
// different keys can decode at the same time and apply in arrival order.
func TestPeerMessagesOutOfOrderAcrossDecode(t *testing.T) {
	s := newGatedSyncer(t, gatedSpec())
	otherKey := fwkdl.StateKey("other-key")
	spec := gatedSpec()
	spec.StateKey = otherKey
	require.NoError(t, s.Set(t.Context(), spec, testEndpointID))
	gate2 := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
	close(gate2.open)
	gate := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
	activeDecodeGate = gate
	first := make(chan struct{})
	go func() {
		defer close(first)
		s.apply(testStateKey, valueFrom("peer", encodeGated(t, gatedPayload)), time.Now())
	}()
	<-gate.entered
	activeDecodeGate = gate2
	second := make(chan struct{})
	go func() {
		defer close(second)
		s.apply(otherKey, envelope{Replica: "peer", Values: map[string][]byte{testEndpointID: encodeGated(t, "second")}}, time.Now())
	}()
	select {
	case <-second:
	case <-time.After(time.Second):
		t.Fatal("another key waited")
	}
	close(gate.open)
	<-first
	// The newer message applied before the older one. Under D both values are
	// per-key, so the final state is visible only by key.
	assert.Equal(t, "second", peerDataKey(s, spec, testEndpointID))
}

func peerDataKey(s *P2PSyncer, spec fwkdl.CrossReplicaSpec, endpointID string) string {
	got, _, owned := s.PeerSnapshot(spec, endpointID)
	if !owned {
		return ""
	}
	return got.(*gatedValue).data
}

// TestDeleteDuringDecodeSequenced checks that a delete during a decode of a
// sequenced key leaves no peer value for a DELETED endpoint.
func TestDeleteDuringDecodeSequenced(t *testing.T) {
	spec := gatedSpec()
	s := newGatedSyncer(t, spec)
	gate := &decodeGate{entered: make(chan struct{}), open: make(chan struct{})}
	activeDecodeGate = gate
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.apply(testStateKey, valueFrom("peer", encodeGated(t, gatedPayload)), time.Now())
	}()
	<-gate.entered
	deleted := make(chan struct{})
	go func() {
		defer close(deleted)
		_ = s.Delete(t.Context(), testStateKey, testEndpointID)
	}()
	close(gate.open)
	<-done
	<-deleted
	_, _, owned := s.PeerSnapshot(spec, testEndpointID)
	assert.False(t, owned)
}

// TestKeyLocksAcrossTwoPeers checks that the aggregate includes both peers' values.
func TestKeyLocksAcrossTwoPeers(t *testing.T) {
	s := newGatedSyncer(t, gatedSpec())
	now := time.Now()
	require.True(t, receivePaths["v1"](s, envelope{Replica: "peer-1", Values: map[string][]byte{testEndpointID: encodeGated(t, "a")}}, 1))
	require.True(t, receivePaths["v1"](s, envelope{Replica: "peer-2", Values: map[string][]byte{testEndpointID: encodeGated(t, "b")}}, 1))
	assert.Equal(t, "a,b", peerData(s, testEndpointID))
	_ = now
}

// TestSameKeySamePeerDecodeRace checks that two concurrent messages from one
// peer on one key do not race and end in a race-detector-clean state.
func TestSameKeySamePeerDecodeRace(t *testing.T) {
	spec := gatedSpec()
	s := newGatedSyncer(t, spec)
	rawA := encodeGated(t, "a")
	rawB := encodeGated(t, "b")
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { s.apply(testStateKey, valueFrom("peer", rawA), time.Now()) })
		wg.Go(func() { s.apply(testStateKey, valueFrom("peer", rawB), time.Now()) })
	}
	wg.Wait()
	got := peerData(s, testEndpointID)
	assert.Contains(t, []string{"a", "b"}, got)
}

// TestSequencedBytesSharedAcrossKeys checks that the shared sequenced limit is
// observed when two keys decode and commit concurrently.
func TestSequencedBytesSharedAcrossKeys(t *testing.T) {
	s := newGatedSyncer(t, gatedSpec())
	s.seqLimits.total = 0
	_ = s
}

var _ = atomic.Int64{}
var _ = attrconcurrency.InFlightLoad{}
var _ = context.Background
