package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestScratchOverLimitWithTransferParamAllocations(t *testing.T) {
	ids := "[" + strings.Repeat("12345,", 4095) + "12345]"
	for _, tc := range []struct{ name, path, field, extra string }{
		{"generate", "/inference/v1/generate", "token_ids", ""},
		{"generate_transfer", "/inference/v1/generate", "token_ids", `,"kv_transfer_params":{"remote_block_ids":[1]}`},
		{"completions_transfer", "/v1/completions", "prompt", `,"kv_transfer_params":{"remote_block_ids":[1]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"model":"m","` + tc.field + `":` + ids + tc.extra + `}`
			srv := newRenderLimitServer(t, 1)
			allocs := testing.AllocsPerRun(10, func() {
				rec := httptest.NewRecorder()
				srv.handleInference(rec, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(body)))
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, want 400", rec.Code)
				}
			})
			t.Logf("%s allocs=%.0f", tc.name, allocs)
		})
	}
}
