/*
Copyright 2025 The llm-d Authors.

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

package kvblock_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	miniredisserver "github.com/alicebob/miniredis/v2/server"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	. "github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
)

// createRedisIndexForTesting creates a new RedisIndex with a mock Redis server for testing.
func createRedisIndexForTesting(t testing.TB) Index {
	t.Helper()
	server, err := miniredis.Run()
	require.NoError(t, err)

	// Store server reference for cleanup
	t.Cleanup(func() {
		server.Close()
	})

	redisConfig := &RedisIndexConfig{
		Address: server.Addr(),
	}
	index, err := NewRedisIndex(redisConfig)
	require.NoError(t, err)
	return index
}

// TestRedisIndexBehavior tests the Redis index implementation using common test behaviors.
func TestRedisIndexBehavior(t *testing.T) {
	testCommonIndexBehavior(t, createRedisIndexForTesting)
}

func TestRedisClear_SkipsNonHashKeys(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)
	defer server.Close()

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	ctx := t.Context()
	const coordinationKey = "coord:revision:request-1"
	keys := []BlockHash{111, 222}
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, nil, keys, []PodEntry{target, keeper}))
	require.NoError(t, server.Set(coordinationKey, "v1"))
	var coordinationHKeys atomic.Int64
	server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, args ...string) bool {
		if command == "HKEYS" && len(args) == 1 && args[0] == coordinationKey {
			coordinationHKeys.Add(1)
		}
		return false
	})

	require.NoError(t, index.Clear(ctx, target.PodIdentifier))
	require.Zero(t, coordinationHKeys.Load(), "Clear must not read coordination strings as hashes")

	for _, key := range keys {
		result, err := index.Lookup(ctx, []BlockHash{key}, nil)
		require.NoError(t, err)
		require.Equal(t, []PodEntry{keeper}, result[key])
	}
	value, err := server.Get(coordinationKey)
	require.NoError(t, err)
	require.Equal(t, "v1", value)
}

func TestRedisClear_ConnectionFailureReturnsError(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	server.Close()

	require.ErrorContains(t, index.Clear(t.Context(), "target"), "clear scan failed")
}

// Once the cleared pod was the only holder of a block, no engine-key Evict will
// ever arrive for it, so Clear has to drop the block's engine mapping itself.
func TestRedisClear_PrunesEngineMappingsOfEmptiedRequestKeys(t *testing.T) {
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
	type add struct {
		engineKeys, requestKeys []BlockHash
		pods                    []PodEntry
	}
	tests := []struct {
		name string
		adds []add
		// orphans are engine mappings whose request keys no pod holds.
		orphans  map[string]string
		wantGone []BlockHash
		wantKept map[BlockHash]BlockHash
	}{
		{
			name:     "only_holder_mapping_removed",
			adds:     []add{{[]BlockHash{1001, 1002}, []BlockHash{2001, 2002}, []PodEntry{target}}},
			wantGone: []BlockHash{1001, 1002},
		},
		{
			// many:1, so engine:1001 also holds the EmptyBlockHash mark.
			name:     "mapping_ending_inside_canonical_block_removed",
			adds:     []add{{[]BlockHash{1001, 1002}, []BlockHash{2001}, []PodEntry{target}}},
			wantGone: []BlockHash{1001, 1002},
		},
		{
			name:     "block_held_by_another_pod_kept",
			adds:     []add{{[]BlockHash{1001}, []BlockHash{2001}, []PodEntry{target, keeper}}},
			wantKept: map[BlockHash]BlockHash{1001: 2001},
		},
		{
			name: "engine_key_with_one_request_key_still_held_kept",
			adds: []add{
				{[]BlockHash{1001}, []BlockHash{2001, 2002}, []PodEntry{target}},
				{nil, []BlockHash{2001}, []PodEntry{keeper}},
			},
			wantKept: map[BlockHash]BlockHash{1001: 2002},
		},
		{
			name:     "mapping_already_empty_before_clear_pruned",
			adds:     []add{{[]BlockHash{1002}, []BlockHash{2002}, []PodEntry{keeper}}},
			orphans:  map[string]string{"engine:1001": "2001"},
			wantGone: []BlockHash{1001},
			wantKept: map[BlockHash]BlockHash{1002: 2002},
		},
		{
			name:     "pod_holding_nothing_keeps_live_mappings",
			adds:     []add{{[]BlockHash{1001}, []BlockHash{2001}, []PodEntry{keeper}}},
			wantKept: map[BlockHash]BlockHash{1001: 2001},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
			require.NoError(t, err)
			ctx := t.Context()
			for _, a := range tt.adds {
				require.NoError(t, index.Add(ctx, a.engineKeys, a.requestKeys, a.pods))
			}
			for engineKey, requestKey := range tt.orphans {
				_, err := server.ZAdd(engineKey, 0, requestKey)
				require.NoError(t, err)
			}

			// The second Clear finds nothing to remove and must leave the same state.
			for attempt := 1; attempt <= 2; attempt++ {
				require.NoError(t, index.Clear(ctx, target.PodIdentifier), "Clear %d", attempt)
				for _, engineKey := range tt.wantGone {
					require.False(t, server.Exists("engine:"+engineKey.String()),
						"Clear %d: engine:%s maps only to request keys no pod holds", attempt, engineKey)
				}
				for engineKey, want := range tt.wantKept {
					got, err := index.GetRequestKey(ctx, engineKey)
					require.NoError(t, err, "Clear %d: engine:%s still maps to a held request key", attempt, engineKey)
					require.Equal(t, want, got)
				}
			}
		})
	}
}

// A Redis shared with other writers can hold engine:* keys this index did not
// write. Clear must neither fail on nor modify them.
func TestRedisClear_LeavesForeignEngineKeysUntouched(t *testing.T) {
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	ctx := t.Context()
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2001}, []PodEntry{target}))
	_, err = server.ZAdd("engine:abc", 0, "x")
	require.NoError(t, err)
	// engine:007 parses to 7; resolving it as engine:7 would hit the string below.
	_, err = server.ZAdd("engine:007", 0, "1")
	require.NoError(t, err)
	require.NoError(t, server.Set("engine:7", "foreign"))
	// engine:9 has a canonical name, but its member is not a request key.
	_, err = server.ZAdd("engine:9", 0, "not-a-hash")
	require.NoError(t, err)
	server.HSet("engine:5", "f", "v")
	require.NoError(t, server.Set("unrelated", "v"))

	require.NoError(t, index.Clear(ctx, target.PodIdentifier))

	require.False(t, server.Exists("engine:1001"))
	members, err := server.ZMembers("engine:abc")
	require.NoError(t, err)
	require.Equal(t, []string{"x"}, members)
	members, err = server.ZMembers("engine:007")
	require.NoError(t, err)
	require.Equal(t, []string{"1"}, members)
	members, err = server.ZMembers("engine:9")
	require.NoError(t, err)
	require.Equal(t, []string{"not-a-hash"}, members)
	value, err := server.Get("engine:7")
	require.NoError(t, err)
	require.Equal(t, "foreign", value)
	require.Equal(t, "v", server.HGet("engine:5", "f"))
	value, err = server.Get("unrelated")
	require.NoError(t, err)
	require.Equal(t, "v", value)
}

// A wrong-type key met while pruning one engine key must not fail Clear or stop
// later engine keys from being pruned.
func TestRedisClear_KeepsEngineMappingsWithWrongTypeKeys(t *testing.T) {
	tests := []struct {
		name string
		// stringRequestKey is set to a string value before Clear.
		stringRequestKey string
		// wrongTypeZRangeKey answers ZRANGE with WRONGTYPE, as if its type
		// changed between the SCAN and the resolve pipeline.
		wrongTypeZRangeKey string
		// retypeBeforeScript replaces engine:1001 with a string after it was
		// resolved but before the prune script reads it.
		retypeBeforeScript bool
	}{
		{name: "request_key_holding_a_string", stringRequestKey: "2001"},
		{name: "engine_key_type_changes_after_scan", wrongTypeZRangeKey: "engine:1001"},
		{name: "engine_key_type_changes_before_script", retypeBeforeScript: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
			require.NoError(t, err)
			ctx := t.Context()
			// Two request keys exercise the script's group offsets after an early stop.
			_, err = server.ZAdd("engine:1001", 0, "2001")
			require.NoError(t, err)
			_, err = server.ZAdd("engine:1001", 1, "2002")
			require.NoError(t, err)
			_, err = server.ZAdd("engine:1002", 0, "2003")
			require.NoError(t, err)
			if tt.stringRequestKey != "" {
				require.NoError(t, server.Set(tt.stringRequestKey, "foreign"))
			}
			var retype sync.Once
			server.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
				if tt.retypeBeforeScript && (command == "EVALSHA" || command == "EVAL") {
					retype.Do(func() {
						server.Del("engine:1001")
						_ = server.Set("engine:1001", "foreign")
					})
				}
				if tt.wrongTypeZRangeKey == "" || command != "ZRANGE" || len(args) == 0 || args[0] != tt.wrongTypeZRangeKey {
					return false
				}
				peer.WriteError("WRONGTYPE Operation against a key holding the wrong kind of value")
				return true
			})

			err = index.Clear(ctx, "target")
			server.Server().SetPreHook(nil)

			require.NoError(t, err)
			if tt.retypeBeforeScript {
				value, err := server.Get("engine:1001")
				require.NoError(t, err)
				require.Equal(t, "foreign", value)
			} else {
				members, err := server.ZMembers("engine:1001")
				require.NoError(t, err)
				require.Equal(t, []string{"2001", "2002"}, members)
			}
			require.False(t, server.Exists("engine:1002"), "a clean orphan after the wrong-type group is still pruned")
			if tt.stringRequestKey != "" {
				value, err := server.Get(tt.stringRequestKey)
				require.NoError(t, err)
				require.Equal(t, "foreign", value)
			}
		})
	}
}

func TestRedisClear_EnginePruneFailureReturnsErrorAndRetrySucceeds(t *testing.T) {
	tests := []struct {
		name    string
		command string
		arg     string
		wantErr string
	}{
		{name: "engine_key_scan_fails", command: "SCAN", arg: "zset", wantErr: "clear engine key scan failed"},
		{name: "engine_key_resolve_fails", command: "ZRANGE", wantErr: "failed to resolve engine keys"},
		{name: "prune_script_fails", command: "EVALSHA", wantErr: "failed to prune engine key mappings"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
			require.NoError(t, err)
			ctx := t.Context()
			target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
			keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
			require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2001}, []PodEntry{target, keeper}))
			require.NoError(t, index.Add(ctx, []BlockHash{1002}, []BlockHash{2002}, []PodEntry{target}))
			server.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
				if command != tt.command || (tt.arg != "" && !slices.Contains(args, tt.arg)) {
					return false
				}
				peer.WriteError("ERR injected")
				return true
			})

			require.ErrorContains(t, index.Clear(ctx, target.PodIdentifier), tt.wantErr)
			result, err := index.Lookup(ctx, []BlockHash{2001, 2002}, nil)
			require.NoError(t, err)
			require.Equal(t, map[BlockHash][]PodEntry{2001: {keeper}}, result, "the hash pass completes before the prune")
			require.True(t, server.Exists("engine:1002"))

			server.Server().SetPreHook(nil)
			require.NoError(t, index.Clear(ctx, target.PodIdentifier))
			require.False(t, server.Exists("engine:1002"), "a retry prunes although no pod fields remain")
			got, err := index.GetRequestKey(ctx, 1001)
			require.NoError(t, err)
			require.Equal(t, BlockHash(2001), got)
		})
	}
}

// TestRedisClear_KeepsEngineMappingRefilledBeforePrune runs another pod's Add
// between Clear's hash pass and its engine-key prune. The refilled request key
// is no longer empty, so its engine mapping must stay.
func TestRedisClear_KeepsEngineMappingRefilledBeforePrune(t *testing.T) {
	ctx := t.Context()
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2001}, []PodEntry{target}))

	reached, release := make(chan struct{}), make(chan struct{})
	// Runs before miniredis.RunT's cleanup, so a failed require cannot hang it.
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	var once sync.Once
	server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, args ...string) bool {
		if command == "SCAN" && slices.Contains(args, "zset") {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
		return false
	})

	cleared := make(chan error, 1)
	go func() {
		cleared <- index.Clear(ctx, target.PodIdentifier)
	}()
	select {
	case <-reached:
	case err := <-cleared:
		t.Fatalf("Clear returned without scanning engine keys: %v", err)
	}
	require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2001}, []PodEntry{keeper}))
	unblock()
	require.NoError(t, <-cleared)

	result, err := index.Lookup(ctx, []BlockHash{2001}, nil)
	require.NoError(t, err)
	require.Equal(t, []PodEntry{keeper}, result[2001])
	got, err := index.GetRequestKey(ctx, 1001)
	require.NoError(t, err, "engine mapping removed while keeper's entry remains")
	require.Equal(t, BlockHash(2001), got)
}

// TestRedisClear_KeepsEngineMappingExtendedBeforePrune runs another pod's Add
// of a new request key under the same engine key after Clear read the engine
// members but before its prune script runs. The script only sees the stale
// member list, so it must not drop the engine mapping that now holds 2002.
func TestRedisClear_KeepsEngineMappingExtendedBeforePrune(t *testing.T) {
	ctx := t.Context()
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2001}, []PodEntry{target}))

	reached, release := make(chan struct{}), make(chan struct{})
	// Runs before miniredis.RunT's cleanup, so a failed require cannot hang it.
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	var once sync.Once
	server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, _ ...string) bool {
		// Pause at the prune script, after Clear's ZRANGE read of engine:1001.
		if command == "EVALSHA" || command == "EVAL" {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
		return false
	})

	cleared := make(chan error, 1)
	go func() {
		cleared <- index.Clear(ctx, target.PodIdentifier)
	}()
	select {
	case <-reached:
	case err := <-cleared:
		t.Fatalf("Clear returned without running the prune script: %v", err)
	}
	require.NoError(t, index.Add(ctx, []BlockHash{1001}, []BlockHash{2002}, []PodEntry{keeper}))
	unblock()
	require.NoError(t, <-cleared)

	members, err := server.ZMembers("engine:1001")
	require.NoError(t, err, "engine mapping removed while keeper's request key 2002 remains")
	require.Contains(t, members, "2002")
	result, err := index.Lookup(ctx, []BlockHash{2002}, nil)
	require.NoError(t, err)
	require.Equal(t, []PodEntry{keeper}, result[2002])
}

// miniredis ignores SCAN COUNT, so the hook serves one engine key per page to
// exercise the cursor loop.
func TestRedisClear_PrunesEngineMappingsAcrossScanPages(t *testing.T) {
	ctx := t.Context()
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	target := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{1001, 1002, 1003}, []BlockHash{2001, 2002, 2003}, []PodEntry{target}))
	require.NoError(t, index.Add(ctx, []BlockHash{1004}, []BlockHash{2004}, []PodEntry{keeper}))
	var engineKeys []string
	for _, key := range server.Keys() {
		if strings.HasPrefix(key, "engine:") {
			engineKeys = append(engineKeys, key)
		}
	}
	require.Len(t, engineKeys, 4)
	server.Server().SetPreHook(func(peer *miniredisserver.Peer, command string, args ...string) bool {
		if command != "SCAN" || !slices.Contains(args, "zset") {
			return false
		}
		page, err := strconv.Atoi(args[0])
		if err != nil || page >= len(engineKeys) {
			peer.WriteError("ERR invalid cursor")
			return true
		}
		next := strconv.Itoa(page + 1)
		if page+1 == len(engineKeys) {
			next = "0"
		}
		peer.WriteLen(2)
		peer.WriteBulk(next)
		peer.WriteStrings([]string{engineKeys[page]})
		return true
	})

	require.NoError(t, index.Clear(ctx, target.PodIdentifier))

	for _, engineKey := range []string{"engine:1001", "engine:1002", "engine:1003"} {
		require.False(t, server.Exists(engineKey), "%s maps only to a request key no pod holds", engineKey)
	}
	got, err := index.GetRequestKey(ctx, 1004)
	require.NoError(t, err)
	require.Equal(t, BlockHash(2004), got)
}

// TestRedisIndexEvictLookupFailure verifies that a lookup failure (e.g. lost
// connectivity) is propagated instead of being reported as a successful no-op,
// so callers and metrics do not treat a failed eviction as completed.
func TestRedisIndexEvictLookupFailure(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	server.Close()

	require.Error(t, index.Evict(t.Context(), EngineKey, []BlockHash{0xC1EA00F1}, []PodEntry{{}}))
}

// TestRedisIndexEvictMissingEngineKeyIsNoOp pins the intentional no-op when
// the engine key has no request-key mapping: eviction of an absent key is not
// an error and must not be counted as a failure.
func TestRedisIndexEvictMissingEngineKeyIsNoOp(t *testing.T) {
	index := createRedisIndexForTesting(t)

	require.NoError(t, index.Evict(t.Context(), EngineKey, []BlockHash{0xC1EA00F2}, []PodEntry{{}}))
}

// GetRequestKeys is the strict resolver: a wrong-type engine key is an error,
// not a skipped group as in Clear.
func TestRedisGetRequestKeys_WrongTypeEngineKeyReturnsError(t *testing.T) {
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	require.NoError(t, server.Set("engine:1001", "x"))

	_, err = index.GetRequestKeys(t.Context(), []BlockHash{1001})
	require.ErrorContains(t, err, "WRONGTYPE")
}

// A request key that holds a string never loses its engine mapping: before
// Evict the HDEL pipeline fails with WRONGTYPE, and once the HDELs ran the
// prune script reads it with pcall and keeps the mapping.
func TestRedisEvict_EngineKeyWithStringRequestKeyKeepsMapping(t *testing.T) {
	tests := []struct {
		name string
		// retypeBeforeScript sets the request key to a string after the HDEL
		// pipeline but before the prune script runs.
		retypeBeforeScript bool
		wantErr            string
	}{
		{name: "string_before_evict", wantErr: "WRONGTYPE"},
		{name: "string_before_prune_script", retypeBeforeScript: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
			require.NoError(t, err)
			_, err = server.ZAdd("engine:1001", 0, "2001")
			require.NoError(t, err)
			if !tt.retypeBeforeScript {
				require.NoError(t, server.Set("2001", "foreign"))
			}
			var retype sync.Once
			server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, _ ...string) bool {
				if tt.retypeBeforeScript && (command == "EVALSHA" || command == "EVAL") {
					retype.Do(func() { _ = server.Set("2001", "foreign") })
				}
				return false
			})

			err = index.Evict(t.Context(), EngineKey, []BlockHash{1001}, []PodEntry{{PodIdentifier: "target"}})
			server.Server().SetPreHook(nil)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			members, err := server.ZMembers("engine:1001")
			require.NoError(t, err)
			require.Equal(t, []string{"2001"}, members)
			value, err := server.Get("2001")
			require.NoError(t, err)
			require.Equal(t, "foreign", value)
		})
	}
}

// TestRedisBatchEvictPreservesMappingAndPrunesNext verifies that the batched
// engine-key prune script advances to the next group after a group whose
// request key is retained by another pod's entry.
func TestRedisBatchEvictPreservesMappingAndPrunesNext(t *testing.T) {
	ctx := t.Context()
	index := createRedisIndexForTesting(t)
	pod := PodEntry{PodIdentifier: "target", DeviceTier: "gpu"}
	keeper := PodEntry{PodIdentifier: "keeper", DeviceTier: "gpu"}

	require.NoError(t, index.Add(ctx,
		[]BlockHash{11}, []BlockHash{21, 22}, []PodEntry{pod}))
	require.NoError(t, index.Add(ctx,
		[]BlockHash{12}, []BlockHash{23}, []PodEntry{pod}))
	require.NoError(t, index.Add(ctx,
		nil, []BlockHash{21}, []PodEntry{keeper}))

	require.NoError(t, index.Evict(ctx,
		EngineKey, []BlockHash{11, 12}, []PodEntry{pod}))

	result, err := index.Lookup(ctx, []BlockHash{21}, nil)
	require.NoError(t, err)
	require.Equal(t, []PodEntry{keeper}, result[21])

	for _, key := range []BlockHash{22, 23} {
		result, err := index.Lookup(ctx, []BlockHash{key}, nil)
		require.NoError(t, err)
		require.Empty(t, result[key])
	}

	_, err = index.GetRequestKey(ctx, 11)
	require.NoError(t, err)
	_, err = index.GetRequestKey(ctx, 12)
	require.Error(t, err)
}

// TestRedisIndexEngineEvictKeepsMappingAddedConcurrently holds pod B's HSET,
// which Add sends after its ZADD, until pod A's engine-key eviction of the same
// block has finished. Pod B's entry must stay reachable through its engine key,
// or later removals and child stores for that engine key cannot resolve it.
func TestRedisIndexEngineEvictKeepsMappingAddedConcurrently(t *testing.T) {
	ctx := t.Context()
	server, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(server.Close)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	const (
		engineKey  BlockHash = 9001
		requestKey BlockHash = 1
	)
	podA := PodEntry{PodIdentifier: "10.0.0.1:8000", DeviceTier: "gpu"}
	podB := PodEntry{PodIdentifier: "10.0.0.2:8000", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{engineKey}, []BlockHash{requestKey}, []PodEntry{podA}))

	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, args ...string) bool {
		if command == "HSET" && len(args) > 1 && args[0] == requestKey.String() &&
			strings.Contains(args[1], podB.PodIdentifier) {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
		return false
	})

	added := make(chan error, 1)
	go func() {
		added <- index.Add(ctx, []BlockHash{engineKey}, []BlockHash{requestKey}, []PodEntry{podB})
	}()
	<-reached
	require.NoError(t, index.Evict(ctx, EngineKey, []BlockHash{engineKey}, []PodEntry{podA}))
	close(release)
	require.NoError(t, <-added)

	result, err := index.Lookup(ctx, []BlockHash{requestKey}, nil)
	require.NoError(t, err)
	require.Equal(t, []PodEntry{podB}, result[requestKey])
	got, err := index.GetRequestKey(ctx, engineKey)
	require.NoError(t, err, "engine key mapping removed while pod B's entry remains")
	require.Equal(t, requestKey, got)
}

// Pod B's Add of a new request key under the same engine key lands after pod A's
// engine-key Evict read the engine members but before its prune script runs.
func TestRedisIndexEngineEvictKeepsRequestKeyAppendedBeforePrune(t *testing.T) {
	ctx := t.Context()
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)
	podA := PodEntry{PodIdentifier: "10.0.0.1:8000", DeviceTier: "gpu"}
	podB := PodEntry{PodIdentifier: "10.0.0.2:8000", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, []BlockHash{9001}, []BlockHash{1}, []PodEntry{podA}))

	reached, release := make(chan struct{}), make(chan struct{})
	// Runs before miniredis.RunT's cleanup, so a failed require cannot hang it.
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	var once sync.Once
	server.Server().SetPreHook(func(_ *miniredisserver.Peer, command string, _ ...string) bool {
		if command == "EVALSHA" || command == "EVAL" {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
		return false
	})

	evicted := make(chan error, 1)
	go func() {
		evicted <- index.Evict(ctx, EngineKey, []BlockHash{9001}, []PodEntry{podA})
	}()
	select {
	case <-reached:
	case err := <-evicted:
		t.Fatalf("Evict returned without running the prune script: %v", err)
	}
	require.NoError(t, index.Add(ctx, []BlockHash{9001}, []BlockHash{2}, []PodEntry{podB}))
	unblock()
	require.NoError(t, <-evicted)

	members, err := server.ZMembers("engine:9001")
	require.NoError(t, err, "engine mapping removed while pod B's request key 2 remains")
	require.Contains(t, members, "2")
}

// TestRedisLookup_OneBadKeyDoesNotDiscardOtherMatches verifies that a single
// key with a Redis type conflict (for example a stale key of the wrong type
// sharing the request-key namespace) does not fail keys elsewhere in the
// same Lookup call.
func TestRedisLookup_OneBadKeyDoesNotDiscardOtherMatches(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)
	defer server.Close()

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	goodKey := BlockHash(111)
	err = index.Add(t.Context(), nil, []BlockHash{goodKey},
		[]PodEntry{{PodIdentifier: "pod-a", DeviceTier: "gpu"}})
	require.NoError(t, err)

	// Request keys carry no namespace prefix, so a key of the wrong Redis
	// type can collide with one.
	badKey := BlockHash(222)
	require.NoError(t, server.Set(badKey.String(), "not-a-hash"))

	result, err := index.Lookup(t.Context(), []BlockHash{goodKey, badKey}, sets.Set[string]{})
	require.NoError(t, err)
	require.Contains(t, result, goodKey)
	require.NotContains(t, result, badKey)
}

// TestRedisLookup_ConnectionFailureReturnsError verifies that a Lookup call
// still reports an error when the pipeline round-trip fails outright, rather
// than silently returning an empty result.
func TestRedisLookup_ConnectionFailureReturnsError(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	server.Close()

	result, err := index.Lookup(t.Context(), []BlockHash{111, 222}, sets.Set[string]{})
	require.Error(t, err)
	require.Empty(t, result)
}

// TestRedisLookup_SingleBadKeyIsNotAPipelineFailure verifies that a Lookup
// call for exactly one key -- the shape every single-block prompt uses --
// does not misclassify that key's own WRONGTYPE conflict as a pipeline
// round-trip failure. len(results) == 1 made every result error, which is
// exactly the shape a genuine connection failure also produces.
func TestRedisLookup_SingleBadKeyIsNotAPipelineFailure(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)
	defer server.Close()

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	badKey := BlockHash(222)
	require.NoError(t, server.Set(badKey.String(), "not-a-hash"))

	result, err := index.Lookup(t.Context(), []BlockHash{badKey}, sets.Set[string]{})
	require.NoError(t, err)
	require.Empty(t, result)
}

// TestRedisLookup_AllKeysBadIsNotAPipelineFailure verifies that a Lookup
// call where every key hits a WRONGTYPE conflict reports the same outcome
// as a normal zero-block cache miss (no error, empty result), not a
// pipeline failure -- the same prefix-chain shape as
// TestRedisLookup_SingleBadKeyIsNotAPipelineFailure, just with more than
// one key all erroring the same way.
func TestRedisLookup_AllKeysBadIsNotAPipelineFailure(t *testing.T) {
	server, err := miniredis.Run()
	require.NoError(t, err)
	defer server.Close()

	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	badKey1, badKey2 := BlockHash(222), BlockHash(333)
	require.NoError(t, server.Set(badKey1.String(), "not-a-hash"))
	require.NoError(t, server.Set(badKey2.String(), "not-a-hash"))

	result, err := index.Lookup(t.Context(), []BlockHash{badKey1, badKey2}, sets.Set[string]{})
	require.NoError(t, err)
	require.Empty(t, result)
}

// A lookup that reaches the end of the cached prefix is the normal case on
// almost every request, so it must not log at the default verbosity.
func TestRedisLookup_PrefixEndIsQuietAtDefaultVerbosity(t *testing.T) {
	index := createRedisIndexForTesting(t)
	var logged []string
	logger := funcr.New(func(prefix, args string) {
		logged = append(logged, prefix+" "+args)
	}, funcr.Options{Verbosity: 0})
	ctx := log.IntoContext(context.Background(), logger)

	pod := PodEntry{PodIdentifier: "10.0.0.1:8000", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, nil, []BlockHash{1}, []PodEntry{pod}))

	got, err := index.Lookup(ctx, []BlockHash{1, 2, 3}, sets.New[string]())
	require.NoError(t, err)
	require.Equal(t, map[BlockHash][]PodEntry{1: {pod}}, got)
	require.Empty(t, logged)
}

func TestRedisLookup_SkipsSpeculativeFields(t *testing.T) {
	const (
		legacySpecOrphan = `{"PodIdentifier":"orphan:8000","DeviceTier":"","Speculative":true,"HasGroup":false,"GroupIdx":0}`
		legacySpecTiered = `{"PodIdentifier":"orphan-gpu:8000","DeviceTier":"gpu","Speculative":true,"HasGroup":true,"GroupIdx":1}`
		confirmedNoField = `{"PodIdentifier":"pod-new:8000","DeviceTier":"gpu"}`
	)

	confirmedPod := PodEntry{PodIdentifier: "pod-cpu:8000", DeviceTier: "cpu"}
	confirmedNew := PodEntry{PodIdentifier: "pod-new:8000", DeviceTier: "gpu"}

	tests := []struct {
		name        string
		rawFields   map[BlockHash][]string
		confirmed   map[BlockHash][]PodEntry
		speculative map[BlockHash][]PodEntry
		lookupKeys  []BlockHash
		filter      sets.Set[string]
		want        map[BlockHash][]PodEntry
	}{
		{
			name: "speculative_only_returns_empty",
			rawFields: map[BlockHash][]string{
				1: {legacySpecOrphan},
				2: {legacySpecOrphan},
			},
			lookupKeys: []BlockHash{1, 2},
			want:       map[BlockHash][]PodEntry{},
		},
		{
			name: "skips_speculative_and_keeps_confirmed_on_same_key",
			rawFields: map[BlockHash][]string{
				1: {legacySpecOrphan, legacySpecTiered, confirmedNoField},
			},
			confirmed: map[BlockHash][]PodEntry{
				1: {confirmedPod},
			},
			speculative: map[BlockHash][]PodEntry{
				1: {{PodIdentifier: "orphan-add:8000", Speculative: true}},
			},
			lookupKeys: []BlockHash{1},
			want: map[BlockHash][]PodEntry{
				1: {confirmedPod, confirmedNew},
			},
		},
		{
			name: "speculative_only_key_cuts_prefix_chain",
			rawFields: map[BlockHash][]string{
				2: {legacySpecOrphan},
			},
			confirmed: map[BlockHash][]PodEntry{
				1: {confirmedPod},
				3: {confirmedPod},
			},
			lookupKeys: []BlockHash{1, 2, 3},
			want: map[BlockHash][]PodEntry{
				1: {confirmedPod},
			},
		},
		{
			name: "filtered_lookup_ignores_speculative_match",
			rawFields: map[BlockHash][]string{
				1: {legacySpecOrphan},
			},
			confirmed: map[BlockHash][]PodEntry{
				1: {confirmedPod},
			},
			lookupKeys: []BlockHash{1},
			filter:     sets.New("orphan:8000"),
			want:       map[BlockHash][]PodEntry{},
		},
		{
			name: "repeated_keys_skip_speculative_consistently",
			rawFields: map[BlockHash][]string{
				1: {legacySpecOrphan},
			},
			confirmed: map[BlockHash][]PodEntry{
				1: {confirmedPod},
			},
			lookupKeys: []BlockHash{1, 1},
			want: map[BlockHash][]PodEntry{
				1: {confirmedPod},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := miniredis.RunT(t)
			index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
			require.NoError(t, err)

			ctx := t.Context()
			for key, fields := range tt.rawFields {
				for _, field := range fields {
					server.HSet(key.String(), field, "")
				}
			}
			for key, entries := range tt.confirmed {
				require.NoError(t, index.Add(ctx, nil, []BlockHash{key}, entries))
			}
			for key, entries := range tt.speculative {
				require.NoError(t, index.Add(ctx, nil, []BlockHash{key}, entries))
			}

			got, err := index.Lookup(ctx, tt.lookupKeys, tt.filter)
			require.NoError(t, err)
			require.Len(t, got, len(tt.want))
			for key, wantEntries := range tt.want {
				require.ElementsMatch(t, wantEntries, got[key])
			}
		})
	}
}

func TestRedisClear_RemovesSpeculativeFields(t *testing.T) {
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	ctx := t.Context()
	key := BlockHash(42)
	const orphanField = `{"PodIdentifier":"orphan:8000","DeviceTier":"","Speculative":true,"HasGroup":false,"GroupIdx":0}`
	server.HSet(key.String(), orphanField, "")
	keeper := PodEntry{PodIdentifier: "keeper:8000", DeviceTier: "gpu"}
	require.NoError(t, index.Add(ctx, nil, []BlockHash{key}, []PodEntry{keeper}))

	require.NoError(t, index.Clear(ctx, "orphan:8000"))

	fields, err := server.HKeys(key.String())
	require.NoError(t, err)
	require.NotContains(t, fields, orphanField, "Clear must remove legacy speculative fields from Redis")
	require.Len(t, fields, 1)

	got, err := index.Lookup(ctx, []BlockHash{key}, nil)
	require.NoError(t, err)
	require.Equal(t, []PodEntry{keeper}, got[key])
}

func TestRedisLookup_ConcurrentWithSpeculativeFields(t *testing.T) {
	server := miniredis.RunT(t)
	index, err := NewRedisIndex(&RedisIndexConfig{Address: server.Addr()})
	require.NoError(t, err)

	ctx := t.Context()
	keys := []BlockHash{1, 2, 3, 4}
	confirmed := PodEntry{PodIdentifier: "pod-gpu:8000", DeviceTier: "gpu"}
	speculative := PodEntry{PodIdentifier: "orphan:8000", Speculative: true}
	require.NoError(t, index.Add(ctx, nil, keys, []PodEntry{confirmed, speculative}))

	const workers = 8
	errCh := make(chan error, workers*20+2)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range 20 {
				got, err := index.Lookup(ctx, keys, nil)
				if err != nil {
					errCh <- err
					return
				}
				for _, k := range keys {
					for _, e := range got[k] {
						if e.PodIdentifier == speculative.PodIdentifier {
							errCh <- fmt.Errorf("unexpected speculative entry %+v for key %v", e, k)
							return
						}
					}
				}
			}
		})
	}
	wg.Go(func() {
		for range 10 {
			if err := index.Add(ctx, nil, keys, []PodEntry{confirmed, speculative}); err != nil {
				errCh <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range 5 {
			if err := index.Clear(ctx, speculative.PodIdentifier); err != nil {
				errCh <- err
				return
			}
		}
	})
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}
