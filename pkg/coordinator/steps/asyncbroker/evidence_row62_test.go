package asyncbroker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
)

// evidenceRelay forwards TCP to target. It passes replies until hold() is
// called, then keeps reading from target but drops every reply.
type evidenceRelay struct {
	ln      net.Listener
	target  string
	holding atomic.Bool
	mu      sync.Mutex
	conns   []net.Conn
}

func startEvidenceRelay(t *testing.T, target string) *evidenceRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &evidenceRelay{ln: ln, target: target}
	go r.serve()
	t.Cleanup(r.close)
	return r
}

func (r *evidenceRelay) serve() {
	for {
		c, err := r.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", r.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		r.mu.Lock()
		r.conns = append(r.conns, c, up)
		r.mu.Unlock()
		go func() {
			_, _ = io.Copy(up, c)
			_ = up.Close()
		}()
		go func() {
			buf := make([]byte, 32*1024)
			for {
				n, err := up.Read(buf)
				if n > 0 && !r.holding.Load() {
					if _, werr := c.Write(buf[:n]); werr != nil {
						break
					}
				}
				if err != nil {
					break
				}
			}
			_ = c.Close()
		}()
	}
}

func (r *evidenceRelay) hold() { r.holding.Store(true) }

func (r *evidenceRelay) close() {
	_ = r.ln.Close()
	r.mu.Lock()
	for _, c := range r.conns {
		_ = c.Close()
	}
	r.mu.Unlock()
}

func TestEvidenceRow62ShadowStallMirrorQueue(t *testing.T) {
	primaryMR := miniredis.RunT(t)
	shadowMR := miniredis.RunT(t)
	relay := startEvidenceRelay(t, shadowMR.Addr())

	params := map[string]any{
		"redis_url":     "redis://" + primaryMR.Addr(),
		"wakeup_mode":   "poll",
		"default_queue": "primary-default",
		"routes": []any{
			map[string]any{"model": "test-model", "queue": "primary-team-queue", "tier": "interactive"},
		},
		"mirroring_config": []any{
			map[string]any{
				"redis_url":     "redis://" + relay.ln.Addr().String(),
				"default_queue": "shadow-team-a",
				"routes": []any{
					map[string]any{"model": "test-model", "queue": "shadow-team-a", "tier": "interactive"},
				},
			},
		},
	}
	rawStep, err := New(nil, params)
	require.NoError(t, err)
	step := rawStep.(*Step)
	t.Cleanup(func() { _ = step.Close() })

	relay.hold()

	const prefix = `{"model":"test-model","prompt":"`
	const suffix = `"}`
	body := prefix + strings.Repeat("a", (1<<20)-len(prefix)-len(suffix)) + suffix
	require.Len(t, body, 1<<20)

	headers := map[string]string{
		defaultModeHeader:   "enqueue",
		defaultTenantHeader: "team-a",
	}

	accepted := 0
	start := time.Now()
	for i := range 200 {
		reqCtx, rec := asyncReqCtx(t, body, headers)
		reqCtx.RequestID = fmt.Sprintf("req-%03d", i)
		err := step.Execute(context.Background(), reqCtx)
		if errors.Is(err, pipeline.ErrPipelineDone) && rec.Code == http.StatusAccepted {
			accepted++
		} else {
			t.Logf("request %d not accepted: err=%v code=%d", i, err, rec.Code)
		}
	}
	sent := time.Now()
	t.Logf("accepted=%d/200 send_elapsed=%s waiting_after_send=%d", accepted, sent.Sub(start), len(step.mirrors.submitCh))

	time.Sleep(time.Until(sent.Add(time.Second)))
	t.Logf("waiting_at_1s=%d elapsed=%s", len(step.mirrors.submitCh), time.Since(sent))

	time.Sleep(time.Until(sent.Add(26 * time.Second)))
	t.Logf("waiting_at_26s=%d elapsed=%s", len(step.mirrors.submitCh), time.Since(sent))
}

func TestEvidenceRow62StartupShadowNeverAnswers(t *testing.T) {
	primaryMR := miniredis.RunT(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	})

	params := map[string]any{
		"redis_url":     "redis://" + primaryMR.Addr(),
		"wakeup_mode":   "poll",
		"default_queue": "primary-default",
		"mirroring_config": []any{
			map[string]any{
				"redis_url":     "redis://" + ln.Addr().String(),
				"default_queue": "shadow-team-a",
			},
		},
	}
	start := time.Now()
	_, err = New(nil, params)
	elapsed := time.Since(start)
	require.Error(t, err)
	t.Logf("elapsed=%s err=%q", elapsed, err.Error())
}
