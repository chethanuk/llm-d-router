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

package requestcontrol

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
)

// responsePanicChildEnv names the test a re-executed test binary runs. An
// unrecovered panic kills the whole binary, so each case runs in a child.
const responsePanicChildEnv = "EPP_RESPONSE_PANIC_TEST_ROW"

const (
	panickingStreamingType = "panicking-response-streaming"
	panicStreamingChunks   = 10
)

// panickingResponseStreaming records the CompletionTokens of every chunk it
// sees and panics when panicOn reports true, with panicValue if set. If shared
// is set it is locked on entry and unlocked on return, without defer, so a
// panic leaves it held.
type panickingResponseStreaming struct {
	name       string
	panicOn    func(*fwkrh.Response) bool
	panicValue any
	shared     *sync.Mutex

	mu     sync.Mutex
	tokens []int
}

func (p *panickingResponseStreaming) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: panickingStreamingType, Name: p.name}
}

func (p *panickingResponseStreaming) ResponseBody(_ context.Context, _ *fwksched.InferenceRequest, response *fwkrh.Response, _ *fwkdl.EndpointMetadata) {
	if p.shared != nil {
		p.shared.Lock()
	}
	p.mu.Lock()
	p.tokens = append(p.tokens, response.Usage.CompletionTokens)
	p.mu.Unlock()
	if p.panicOn(response) {
		if p.panicValue != nil {
			panic(p.panicValue)
		}
		panic("boom from " + p.name)
	}
	if p.shared != nil {
		p.shared.Unlock()
	}
}

func (p *panickingResponseStreaming) seen() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.tokens...)
}

func panicOnChunk(chunk int) func(*fwkrh.Response) bool {
	return func(r *fwkrh.Response) bool { return r.Usage.CompletionTokens == chunk }
}

func newSiblingStreaming() *orderTrackingPlugin {
	return &orderTrackingPlugin{typedName: fwkplugin.TypedName{Type: testPostStreamingType, Name: "sibling"}}
}

func (p *orderTrackingPlugin) seen() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.observedTokenCounts...)
}

func chunkRange(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// streamResponse sends n chunks for reqCtx, chunk i carrying CompletionTokens=i,
// the last one with endOfStream. It reports whether the final, synchronous
// HandleResponseBody call returned within timeout.
func streamResponse(ctx context.Context, d *Director, reqCtx *RequestContext, n int, timeout time.Duration) bool {
	for i := range n - 1 {
		reqCtx.Usage = fwkrequest.Usage{CompletionTokens: i}
		d.HandleResponseBody(ctx, reqCtx, false)
	}
	reqCtx.Usage = fwkrequest.Usage{CompletionTokens: n - 1}
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.HandleResponseBody(ctx, reqCtx, true)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// logEntries splits zap dev-mode console output into entries; continuation
// lines such as stack traces stay with the entry they belong to.
func logEntries(out string) []string {
	starts := regexp.MustCompile(`(?m)^\d{4}-\d{2}-\d{2}T`).FindAllStringIndex(out, -1)
	entries := make([]string, 0, len(starts))
	for i, s := range starts {
		end := len(out)
		if i+1 < len(starts) {
			end = starts[i+1][0]
		}
		entries = append(entries, out[s[0]:end])
	}
	return entries
}

func latencySamples(t *testing.T, pluginType, pluginName string) uint64 {
	t.Helper()
	m := &dto.Metric{}
	obs := metrics.PluginProcessingLatencyObserver(fwkrh.ResponseStreamingExtensionPoint, pluginType, pluginName)
	require.NoError(t, obs.(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

// inPanicChild reports whether the caller is the re-executed child and should
// run the test body. Otherwise it re-executes this test in a child process,
// fails t if the child crashed or failed, and returns false.
func inPanicChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv(responsePanicChildEnv) == t.Name() {
		return true
	}
	parts := strings.Split(t.Name(), "/")
	for i, part := range parts {
		parts[i] = "^" + regexp.QuoteMeta(part) + "$"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run="+strings.Join(parts, "/"), "-test.count=1", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), responsePanicChildEnv+"="+t.Name())
	out, err := cmd.CombinedOutput()
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "HANG_PROBE") {
			t.Log(strings.TrimSpace(line))
		}
	}
	require.NoError(t, err, "child failed or crashed:\n%s", out)
	return false
}

// A panicking ResponseStreaming plugin must not take down the EPP process on
// either the async intermediate-chunk path or the synchronous final chunk.
// Chunks after the panic, and later plugins on the panicked chunk, must still
// run.
func TestDirector_HandleResponseBody_PluginPanicDoesNotCrash(t *testing.T) {
	tests := []struct {
		name       string
		panicChunk int
	}{
		{name: "async_mid_stream_chunk", panicChunk: 2},
		{name: "sync_final_chunk", panicChunk: panicStreamingChunks - 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !inPanicChild(t) {
				return
			}
			ctx := logutil.NewTestLoggerIntoContext(context.Background())
			p := &panickingResponseStreaming{name: "panicker", panicOn: panicOnChunk(tc.panicChunk)}
			sibling := newSiblingStreaming()
			d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p, sibling), "")

			require.True(t, streamResponse(ctx, d, newResponseBodyTestRequestContext(tc.name), panicStreamingChunks, 10*time.Second),
				"final chunk must return")
			require.Equal(t, chunkRange(panicStreamingChunks), p.seen(), "chunks after the panic must still reach the plugin")
			require.Equal(t, chunkRange(panicStreamingChunks), sibling.seen(), "later plugins must still see every chunk")
		})
	}
}

func TestDirector_HandleResponseBody_PluginPanicLogsOncePerRequest(t *testing.T) {
	if !inPanicChild(t) {
		return
	}
	var buf bytes.Buffer
	ctx := log.IntoContext(context.Background(), logutil.NewTestLoggerWithWriter(&buf))
	p := &panickingResponseStreaming{name: "always-panicker", panicOn: func(*fwkrh.Response) bool { return true }}
	d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p), "")

	const chunks = 100
	require.True(t, streamResponse(ctx, d, newResponseBodyTestRequestContext("always"), chunks, 10*time.Second))
	require.Len(t, p.seen(), chunks)

	var errs []string
	for _, e := range logEntries(buf.String()) {
		if strings.Contains(e, "\tERROR\t") {
			errs = append(errs, e)
		}
	}
	require.Len(t, errs, 1, "want one ERROR for the request, got:\n%s", strings.Join(errs, "\n"))
	require.Contains(t, errs[0], "boom from always-panicker", "the ERROR must carry the panic value")
	require.Contains(t, errs[0], "director_response_panic_test.go", "the ERROR must carry the panicking plugin's stack")
}

func TestDirector_HandleResponseBody_PluginPanicRecordsNoLatencyOrSuccess(t *testing.T) {
	if !inPanicChild(t) {
		return
	}
	var buf bytes.Buffer
	ctx := log.IntoContext(context.Background(), logutil.NewTestLoggerWithWriter(&buf))
	p := &panickingResponseStreaming{name: "observed-panicker", panicOn: func(*fwkrh.Response) bool { return true }}
	sibling := newSiblingStreaming()
	d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p, sibling), "")

	require.True(t, streamResponse(ctx, d, newResponseBodyTestRequestContext("observer"), panicStreamingChunks, 10*time.Second))
	require.Len(t, p.seen(), panicStreamingChunks)

	require.Zero(t, latencySamples(t, panickingStreamingType, "observed-panicker"), "a panicked call is not a latency sample")
	require.Equal(t, uint64(panicStreamingChunks), latencySamples(t, testPostStreamingType, "sibling"))

	var panickerOK, siblingOK int
	for _, e := range logEntries(buf.String()) {
		if !strings.Contains(e, "Completed running ResponseStreaming plugin successfully") {
			continue
		}
		switch {
		case strings.Contains(e, "observed-panicker"):
			panickerOK++
		case strings.Contains(e, "sibling"):
			siblingOK++
		}
	}
	require.Zero(t, panickerOK, "a panicked call must not log success")
	require.Equal(t, panicStreamingChunks, siblingOK)
}

// The plugin panics while holding its own lock. The director must still finish
// the request whose final chunk panicked. Whether later calls into that plugin
// block depends on the plugin, so it is logged rather than asserted.
func TestDirector_HandleResponseBody_PluginPanicHoldingLockDoesNotHangRequest(t *testing.T) {
	if !inPanicChild(t) {
		return
	}
	ctx := logutil.NewTestLoggerIntoContext(context.Background())
	var panicked atomic.Bool
	p := &panickingResponseStreaming{
		name:   "lock-holder",
		shared: &sync.Mutex{},
		panicOn: func(r *fwkrh.Response) bool {
			return r.EndOfStream && panicked.CompareAndSwap(false, true)
		},
	}
	d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p), "")

	require.True(t, streamResponse(ctx, d, newResponseBodyTestRequestContext("first"), panicStreamingChunks, 5*time.Second),
		"the request whose final chunk panicked must complete")
	second := streamResponse(ctx, d, newResponseBodyTestRequestContext("second"), panicStreamingChunks, 2*time.Second)
	t.Logf("HANG_PROBE sync_final_panic: second request on same plugin completed=%v", second)

	var asyncPanicked atomic.Bool
	q := &panickingResponseStreaming{
		name:   "lock-holder-async",
		shared: &sync.Mutex{},
		panicOn: func(r *fwkrh.Response) bool {
			return r.Usage.CompletionTokens == 2 && asyncPanicked.CompareAndSwap(false, true)
		},
	}
	d2 := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(q), "")
	same := streamResponse(ctx, d2, newResponseBodyTestRequestContext("async-lock"), panicStreamingChunks, 2*time.Second)
	t.Logf("HANG_PROBE async_mid_stream_panic: same request completed=%v", same)
}

// http.ErrAbortHandler is the net/http sentinel for aborting a handler on
// purpose, so recovery must pass it through rather than swallow it.
func TestDirector_HandleResponseBody_PluginErrAbortHandlerPropagates(t *testing.T) {
	ctx := logutil.NewTestLoggerIntoContext(context.Background())
	p := &panickingResponseStreaming{
		name:       "aborter",
		panicOn:    func(r *fwkrh.Response) bool { return r.EndOfStream },
		panicValue: http.ErrAbortHandler,
	}
	d := NewDirectorWithConfig(nil, &mockScheduler{}, nil, nil, NewConfig().WithResponseStreamingPlugins(p), "")
	reqCtx := newResponseBodyTestRequestContext("abort")
	d.HandleResponseBody(ctx, reqCtx, false)

	require.PanicsWithValue(t, http.ErrAbortHandler, func() { d.HandleResponseBody(ctx, reqCtx, true) })
}
