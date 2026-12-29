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

package kvevents //nolint:testpackage // controls the queue handoff at cancellation

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/llm-d/llm-d-router/pkg/common/grpc/vllm/gen/vllmpb"
)

func TestGRPCSubscriberCancellationFencesQueuedBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Concurrency = 1
		consumer := &recordingConsumer{}
		pool, err := NewConsumerPool(cfg, &sourceEndpointAdapter{}, consumer)
		require.NoError(t, err)
		defer pool.Shutdown(t.Context())

		sub := &grpcSubscriber{pool: pool, source: "serving:8000", model: "model"}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		finished := make(chan bool, 1)
		go func() { finished <- sub.deliver(ctx, 1, EventBatch{}) }()
		synctest.Wait()
		require.Len(t, pool.queues, 1)
		require.Equal(t, 1, pool.queues[0].Len())
		select {
		case <-finished:
			t.Fatal("receive loop advanced before the worker acknowledged its batch")
		default:
		}

		cancel()
		sub.retire(true)
		require.False(t, <-finished)
		require.False(t, sub.deliver(t.Context(), 2, EventBatch{}), "retired subscribers cannot enqueue again")

		pool.Start(t.Context())
		synctest.Wait()
		require.Equal(t, []string{"reset:serving:8000"}, consumer.operations)
	})
}

type grpcLifecycleTestAdapter struct {
	sourceEndpointAdapter
}

func (*grpcLifecycleTestAdapter) ParseGRPCResponse(*vllmpb.SubscribeKvEventsResponse) (uint64, EventBatch, error) {
	return 0, EventBatch{}, nil
}

func TestEnsureGRPCSubscriberReplacesExitedStream(t *testing.T) {
	cfg := DefaultConfig()
	pool, err := NewConsumerPool(cfg, &grpcLifecycleTestAdapter{}, &recordingConsumer{})
	require.NoError(t, err)
	defer pool.Shutdown(t.Context())

	manager := NewSubscriberManager(pool)
	defer manager.Shutdown(t.Context())
	attempts := make(chan struct{}, 2)
	discover := func(context.Context, grpc.ClientConnInterface) (uint32, string, error) {
		attempts <- struct{}{}
		return 0, "", status.Error(codes.Unimplemented, "publisher unsupported")
	}
	const endpoint = "127.0.0.1:12345"
	for range 2 {
		require.NoError(t, manager.EnsureGRPCSubscriber(t.Context(), "pod", endpoint, endpoint, discover))
		select {
		case <-attempts:
		case <-time.After(3 * time.Second):
			t.Fatal("subscriber did not start")
		}
		require.Eventually(t, func() bool {
			ids, _ := manager.GetActiveSubscribers()
			return len(ids) == 0
		}, 3*time.Second, 10*time.Millisecond, "a terminal stream must not remain active")
	}
}
