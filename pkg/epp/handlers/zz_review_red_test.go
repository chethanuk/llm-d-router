package handlers

import (
	"testing"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/stretchr/testify/require"
)

func TestReviewDropRequestedUsageFrameSpaceless(t *testing.T) {
	content := "data:{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"
	frame := "data:{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1,\"total_tokens\":6}}\n\n"
	done := "data:[DONE]\n\n"
	for _, tc := range []struct{ name, stream, want string }{
		{"spaced", "data: " + frame[6:], "data: " + frame[6:]},
		{"spaceless", content + frame + done, content + done},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqCtx := &RequestContext{
				StreamUsageRequested: true,
				Response:             &Response{Headers: map[string]string{reqcommon.HeaderContentType: "text/event-stream"}},
			}
			got := string(reqCtx.dropRequestedUsageFrame([]byte(content+frame+done), true))
			require.Equal(t, content+done, got)
		})
	}
}

var tc_dummy = 0
