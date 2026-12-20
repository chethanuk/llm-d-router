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

package http

import (
	"context"
	"errors"
	"io"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
)

// scriptedClient answers a filtered request with filtered and an unfiltered one with
// unfilteredErr, or with the full payload when that is nil.
type scriptedClient struct {
	filtered      map[string]int
	unfilteredErr error
	// cancelPoll, when set, cancels the poll context as the unfiltered request arrives.
	cancelPoll context.CancelFunc
}

func (c scriptedClient) Get(ctx context.Context, target *url.URL, _ Addressable, _ func(io.Reader) (any, error)) (any, error) {
	if len(target.Query()["name[]"]) > 0 {
		return c.filtered, nil
	}
	if c.cancelPoll != nil {
		c.cancelPoll()
		return nil, context.Cause(ctx)
	}
	if c.unfilteredErr != nil {
		return nil, c.unfilteredErr
	}
	return map[string]int{"need": 1, "other": 1}, nil
}

// A failed unfiltered retry must not discard a usable filtered answer, only an empty one.
func TestFilterFallbackRetryFailure(t *testing.T) {
	boom := errors.New("500")
	tests := []struct {
		name     string
		filtered map[string]int
		retryErr error
		cancel   bool // the poll context is cancelled while the retry is in flight
		want     map[string]int
		wantErr  error
	}{
		{name: "partial_answer_kept_when_retry_fails", filtered: map[string]int{"other": 1}, retryErr: boom, want: map[string]int{"other": 1}},
		{name: "empty_answer_errors_when_retry_fails", filtered: map[string]int{}, retryErr: boom, wantErr: boom},
		{name: "cancelled_poll_errors_despite_partial_answer", filtered: map[string]int{"other": 1}, cancel: true, wantErr: context.Canceled},
		{name: "partial_answer_replaced_when_retry_succeeds", filtered: map[string]int{"other": 1}, want: map[string]int{"need": 1, "other": 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cl := scriptedClient{filtered: tc.filtered, unfilteredErr: tc.retryErr}
			if tc.cancel {
				cl.cancelPoll = cancel
			}
			ds := newFilterTestDS(cl,
				WithRawQueryProvider(func() string { return "name%5B%5D=m" }),
				WithRetryUnfilteredOnEmpty(func(v any) bool { _, ok := v.(map[string]int)["need"]; return !ok }),
			)
			ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{MetricsHost: "10.0.0.1:30000"}, fwkdl.NewMetrics())
			got, err := ds.Poll(ctx, ep)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				if tc.cancel {
					ds.filterFallbackMu.RLock()
					assert.Empty(t, ds.filterFallbackUntil, "a cancelled retry must not memoize the fallback")
					ds.filterFallbackMu.RUnlock()
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
