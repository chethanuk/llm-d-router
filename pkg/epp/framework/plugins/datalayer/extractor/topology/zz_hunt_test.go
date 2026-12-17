package topology

import (
	"context"
	"testing"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
)

// An endpoint first seen without the hostname label stays in the nodeName
// fallback map after a later update adds the label, so the next pod event
// overwrites the label-derived hostname with spec.nodeName.
func TestHunt_LabelAddedLater_NotOverwrittenByNodeName(t *testing.T) {
	_, epH, podH := getHandlers(t, nil)
	ctx := context.Background()

	ep := newRankEndpoint("worker-h", 0, nil)
	if err := epH.Extract(ctx, epEvent(fwkdl.EventAddOrUpdate, ep)); err != nil {
		t.Fatal(err)
	}

	meta := ep.GetMetadata().Clone()
	meta.Labels = map[string]string{"kubernetes.io/hostname": "label-host"}
	ep.UpdateMetadata(meta)
	if err := epH.Extract(ctx, epEvent(fwkdl.EventAddOrUpdate, ep)); err != nil {
		t.Fatal(err)
	}
	if got, _ := readTopology(ep); got == nil || got.Hostname != "label-host" {
		t.Fatalf("after label update: %+v", got)
	}

	if err := podH.Extract(ctx, podEvent(fwkdl.EventAddOrUpdate, makePod("worker-h", "node-1", true))); err != nil {
		t.Fatal(err)
	}
	got, _ := readTopology(ep)
	if got == nil || got.Hostname != "label-host" {
		t.Errorf("hostname = %+v, want label-host (label must win over spec.nodeName)", got)
	}
}
