package multimodal

import (
	"testing"

	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrmm "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/multimodal"
)

func TestHuntFailedRequest(t *testing.T) {
	for _, tt := range []struct {
		name string
		resp *fwkrh.Response
		want int
	}{
		{"control_200", &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural, Headers: map[string]string{reqcommon.PseudoHeaderStatus: "200"}}, 1},
		{"status_503", &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseNatural, Headers: map[string]string{reqcommon.PseudoHeaderStatus: "503"}}, 0},
		{"abort_before_first_chunk", &fwkrh.Response{StartOfStream: true, EndOfStream: true, TerminationCause: fwkrh.TerminationCauseClientDisconnect}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := newTestProducer(t, nil, nil)
			ep := newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"})
			first := requestWithHashes("first", map[string]int{"img": 1})
			require.NoError(t, p.Produce(t.Context(), first, []scheduling.Endpoint{ep}))
			require.NoError(t, p.PreRequest(t.Context(), first, schedulingResult(ep)))
			p.ResponseBody(t.Context(), first, tt.resp, ep.GetMetadata())
			second := requestWithHashes("second", map[string]int{"img": 1})
			require.NoError(t, p.Produce(t.Context(), second, []scheduling.Endpoint{ep}))
			raw, _ := ep.Get(p.dk)
			got := len(raw.(*attrmm.EncoderCacheMatchInfo).MatchedItems())
			t.Logf("matched=%d want=%d", got, tt.want)
			if got != tt.want {
				t.Errorf("matched=%d want=%d", got, tt.want)
			}
		})
	}
}

func TestHuntAbandoned(t *testing.T) {
	p := newTestProducer(t, nil, nil)
	ep := newEndpoint(k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"})
	first := requestWithHashes("first", map[string]int{"img": 1})
	require.NoError(t, p.Produce(t.Context(), first, []scheduling.Endpoint{ep}))
	require.NoError(t, p.PreRequest(t.Context(), first, schedulingResult(ep)))
	p.RequestAbandoned(t.Context(), first)
	second := requestWithHashes("second", map[string]int{"img": 1})
	require.NoError(t, p.Produce(t.Context(), second, []scheduling.Endpoint{ep}))
	raw, _ := ep.Get(p.dk)
	if got := len(raw.(*attrmm.EncoderCacheMatchInfo).MatchedItems()); got != 0 {
		t.Errorf("abandoned before forwarding: matched=%d want=0", got)
	}
}
