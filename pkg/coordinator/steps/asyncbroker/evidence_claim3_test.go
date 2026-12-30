package asyncbroker

import (
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
)

// Main-side equivalent of the fork's TestMirrorSubmitRetainedPayloadLimit,
// which references fields (submitBudget, mirrorSubmitMaxBytes) that main lacks.
func TestEvidenceClaim3MirrorSubmitRetainedPayloadLimitMain(t *testing.T) {
	submit := &mirrorManager{
		targets:  []*mirrorTarget{{prod: &scriptedShadowProducer{}}},
		submitCh: make(chan mirrorSubmitJob, 4),
		draining: make(chan struct{}),
		logger:   logr.Discard(),
	}
	step := &Step{cfg: &asyncBrokerConfig{}, mirrors: submit}
	req, _ := asyncReqCtx(t, `{"model":"test-model"}`, nil)

	const limit = 32 << 20
	_, admitted := step.mirrorRequest(t.Context(), req, asyncModePassthrough, "team-a", 0, make([]byte, limit))
	require.True(t, admitted, "a payload at the limit fits")
	_, admitted = step.mirrorRequest(t.Context(), req, asyncModePassthrough, "team-a", 0, []byte("{}"))
	require.True(t, admitted, "main has no byte budget; the 2-byte body is also admitted")

	retained := 0
	for len(submit.submitCh) != 0 {
		job := <-submit.submitCh
		retained += len(job.payload)
	}
	t.Logf("retained_bytes=%d", retained)
	require.Equal(t, 33554434, retained)
}
