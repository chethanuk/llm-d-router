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

package burstprefix

import (
	"context"
	"runtime"
	"testing"
	"time"

	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

// BenchmarkProduceCancel runs one batch window per iteration: 1000 requests
// join, some cancel, 200 more arrive, and the batch seals. cancel-ns/op is the
// time from the first cancellation until every canceled Produce returns.
func BenchmarkProduceCancel(b *testing.B) {
	const cohort, arrivals = 1000, 200
	for _, tc := range []struct {
		name     string
		canceled int
	}{
		{"canceled=0", 0},
		{"canceled=250", 250},
		{"canceled=750", 750},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cfg := defaultConfig
			cfg.BlockSizeTokens = 4
			cfg.MaxBatchSize = unlimitedBatchSize
			p, err := newDataProducer(b.Context(), "burst", cfg)
			if err != nil {
				b.Fatal(err)
			}
			request := tokenizedRequest([]uint32{1, 2, 3, 4, 5, 6, 7, 8})
			done := make(chan error, cohort+arrivals)
			canceledDone := make(chan error, cohort)
			produce := func(ctx context.Context, result chan<- error) {
				pods := []fwksched.Endpoint{testEndpoint("pod1"), testEndpoint("pod2")}
				go func() { result <- p.Produce(ctx, request, pods) }()
			}
			// waitFor polls the open batch under the producer lock.
			waitFor := func(open *batch, ready func([]*entry) bool) {
				for {
					p.mu.Lock()
					ok := ready(open.entries)
					p.mu.Unlock()
					if ok {
						return
					}
					runtime.Gosched()
				}
			}
			var cancelTime time.Duration
			b.ReportAllocs()
			for b.Loop() {
				// Installing the batch arms no window timer, so this loop alone
				// decides when it seals.
				open := &batch{sealed: make(chan struct{})}
				p.mu.Lock()
				p.batch = open
				p.mu.Unlock()

				ctx, cancel := context.WithCancel(b.Context())
				for range tc.canceled {
					produce(ctx, canceledDone)
				}
				for range cohort - tc.canceled {
					produce(b.Context(), done)
				}
				waitFor(open, func(entries []*entry) bool { return len(entries) == cohort })

				start := time.Now()
				cancel()
				for range tc.canceled {
					if err := <-canceledDone; err == nil {
						b.Fatal("canceled Produce succeeded")
					}
				}
				cancelTime += time.Since(start)

				var last *entry
				for range arrivals {
					p.mu.Lock()
					if n := len(open.entries); n > 0 {
						last = open.entries[n-1]
					}
					p.mu.Unlock()
					produce(b.Context(), done)
					waitFor(open, func(entries []*entry) bool {
						return len(entries) > 0 && entries[len(entries)-1] != last
					})
				}

				p.seal(open)
				for range cohort - tc.canceled + arrivals {
					if err := <-done; err != nil {
						b.Fatal(err)
					}
				}
			}
			if tc.canceled > 0 {
				b.ReportMetric(float64(cancelTime.Nanoseconds())/float64(b.N), "cancel-ns/op")
			}
		})
	}
}
