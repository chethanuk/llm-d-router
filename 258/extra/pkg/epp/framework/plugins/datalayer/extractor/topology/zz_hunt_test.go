package topology

import (
	"context"
	"testing"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/stretchr/testify/require"
)

func TestHuntLabelsRemoved(t *testing.T) {
	_, h, _ := getHandlers(t, nil)
	ep := newRankEndpoint("p", 0, map[string]string{defaultZoneLabel: "z1"})
	require.NoError(t, h.Extract(context.Background(), epEvent(fwkdl.EventAddOrUpdate, ep)))
	ep.UpdateMetadata(newRankEndpoint("p", 0, map[string]string{}).GetMetadata())
	require.NoError(t, h.Extract(context.Background(), epEvent(fwkdl.EventAddOrUpdate, ep)))
	got, ok := readTopology(ep)
	t.Logf("after label removal: %+v ok=%v", got, ok)
	require.False(t, ok)
}
