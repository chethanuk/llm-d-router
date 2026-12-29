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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/llm-d/llm-d-router/pkg/common/grpc/grpctest"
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

type grpcLifecycleTestServer struct {
	vllmpb.UnimplementedControlServer
	vllmpb.UnimplementedKvEventsServer
	initialError codes.Code
	calls        atomic.Int32
	subscribed   chan struct{}
}

func (s *grpcLifecycleTestServer) GetKvEventSources(context.Context, *vllmpb.GetKvEventSourcesRequest) (*vllmpb.GetKvEventSourcesResponse, error) {
	if s.calls.Add(1) == 1 {
		return nil, status.Error(s.initialError, "publisher not yet available")
	}
	return &vllmpb.GetKvEventSourcesResponse{}, nil
}

func (s *grpcLifecycleTestServer) SubscribeKvEvents(_ *vllmpb.SubscribeKvEventsRequest, stream vllmpb.KvEvents_SubscribeKvEventsServer) error {
	select {
	case s.subscribed <- struct{}{}:
	default:
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestGRPCSubscriberRetriesDiscoveryWithoutEndpointUpdate(t *testing.T) {
	for _, code := range []codes.Code{codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated} {
		t.Run(code.String(), func(t *testing.T) {
			pool, err := NewConsumerPool(DefaultConfig(), &grpcLifecycleTestAdapter{}, &recordingConsumer{})
			require.NoError(t, err)
			defer pool.Shutdown(t.Context())

			manager := NewSubscriberManager(pool)
			defer manager.Shutdown(t.Context())
			server := &grpcLifecycleTestServer{initialError: code, subscribed: make(chan struct{}, 1)}
			endpoint := grpctest.StartGRPCServer(t, func(s *grpc.Server) {
				vllmpb.RegisterControlServer(s, server)
				vllmpb.RegisterKvEventsServer(s, server)
			})
			discover := func(ctx context.Context, conn grpc.ClientConnInterface) (uint32, string, error) {
				_, err := vllmpb.NewControlClient(conn).GetKvEventSources(ctx, &vllmpb.GetKvEventSourcesRequest{})
				return 0, "model", err
			}
			require.NoError(t, manager.EnsureGRPCSubscriber(t.Context(), "pod", endpoint, endpoint, discover))
			select {
			case <-server.subscribed:
			case <-time.After(10 * time.Second):
				t.Fatal("stream did not start without another endpoint notification")
			}
			require.EqualValues(t, 2, server.calls.Load())
			ids, _ := manager.GetActiveSubscribers()
			require.Equal(t, []string{"pod"}, ids)
		})
	}
}
