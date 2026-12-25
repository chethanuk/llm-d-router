package multimodal

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrmm "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/multimodal"
)

func TestFailedRequestLeavesNoMatch(t *testing.T) {
	status := func(s string) *fwkrh.Response {
		return &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural,
			Headers: map[string]string{reqcommon.PseudoHeaderStatus: s}}
	}
	disconnect := &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseClientDisconnect}
	for _, tt := range []struct {
		name    string
		send    bool
		abandon bool
		resp    *fwkrh.Response
		want    int
	}{
		{name: "never_seen", want: 0},
		{name: "status_200", send: true, resp: status("200"), want: 1},
		{name: "status_503", send: true, resp: status("503"), want: 0},
		{name: "abandoned_after_prerequest", send: true, abandon: true, resp: status("503"), want: 0},
		{name: "client_disconnect_before_first_chunk", send: true, resp: disconnect, want: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := newTestProducer(t, nil, nil)
			ep := newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"})
			if tt.send {
				first := requestWithHashes("first", map[string]int{"img": 1})
				require.NoError(t, p.Produce(t.Context(), first, []scheduling.Endpoint{ep}))
				require.NoError(t, p.PreRequest(t.Context(), first, schedulingResult(ep)))
				if tt.abandon {
					p.RequestAbandoned(t.Context(), first)
				}
				p.ResponseBody(t.Context(), first, tt.resp, ep.GetMetadata())
				time.Sleep(50 * time.Millisecond) // the release after a state delete runs in a goroutine
			}
			second := requestWithHashes("second", map[string]int{"img": 1})
			require.NoError(t, p.Produce(t.Context(), second, []scheduling.Endpoint{ep}))
			raw, ok := ep.Get(p.dk)
			require.True(t, ok)
			require.Len(t, raw.(*attrmm.EncoderCacheMatchInfo).MatchedItems(), tt.want)
		})
	}
}
