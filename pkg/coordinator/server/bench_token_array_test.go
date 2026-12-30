package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/coordinator/gateway"
	"github.com/llm-d/llm-d-router/pkg/coordinator/pipeline"
	"github.com/llm-d/llm-d-router/pkg/coordinator/steps"
)

const benchGatewayURL = "http://gateway-stub.invalid"

func buildBenchBody(field string, n int) []byte {
	var b strings.Builder
	b.WriteString(`{"model":"m","`)
	b.WriteString(field)
	b.WriteString(`":[`)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(12345 + i%50000))
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

func runBenchPipeline(ctx context.Context, render pipeline.Step, path string, raw []byte) ([]uint32, []byte, error) {
	body, err := decodeRequestBody(raw)
	if err != nil {
		return nil, nil, err
	}
	rc := &pipeline.RequestContext{OriginalPath: path, Body: body}
	if err := render.Execute(ctx, rc); err != nil {
		return nil, nil, err
	}
	out, err := reqcommon.MarshalRequestBody(rc.Body)
	if err != nil {
		return nil, nil, err
	}
	return rc.TokenIDs, out, nil
}

func benchRenderStep(b *testing.B) pipeline.Step {
	b.Helper()
	gw := gateway.NewWithTransport(&http.Transport{}, benchGatewayURL)
	render, err := steps.NewRenderStep(gw, map[string]any{"max_total_tokens": 0, "address": benchGatewayURL})
	if err != nil {
		b.Fatal(err)
	}
	return render
}

func TestBenchTokenArrayParity(t *testing.T) {
	gw := gateway.NewWithTransport(&http.Transport{}, benchGatewayURL)
	render, err := steps.NewRenderStep(gw, map[string]any{"max_total_tokens": 0, "address": benchGatewayURL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, tc := range []struct{ name, path, field string }{
		{"completions", reqcommon.PathCompletions, reqcommon.FieldPrompt},
		{"generate", reqcommon.PathVLLMGenerate, "token_ids"},
	} {
		for _, n := range []int{128, 4096, 32768} {
			raw := buildBenchBody(tc.field, n)
			ids, out, err := runBenchPipeline(ctx, render, tc.path, raw)
			if err != nil {
				t.Fatalf("%s/%d: %v", tc.name, n, err)
			}
			if len(ids) != n {
				t.Fatalf("%s/%d: got %d ids", tc.name, n, len(ids))
			}
			for i, id := range ids {
				if want := uint32(12345 + i%50000); id != want {
					t.Fatalf("%s/%d: id[%d]=%d want %d", tc.name, n, i, id, want)
				}
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(out, &fields); err != nil {
				t.Fatalf("%s/%d: forwarded not JSON: %v", tc.name, n, err)
			}
			var forwarded []uint32
			if err := json.Unmarshal(fields[tc.field], &forwarded); err != nil {
				t.Fatalf("%s/%d: forwarded field: %v", tc.name, n, err)
			}
			if len(forwarded) != n {
				t.Fatalf("%s/%d: forwarded %d ids", tc.name, n, len(forwarded))
			}
			for i := range forwarded {
				if forwarded[i] != ids[i] {
					t.Fatalf("%s/%d: forwarded id[%d]=%d want %d", tc.name, n, i, forwarded[i], ids[i])
				}
			}
			idBytes := make([]byte, 4*len(ids))
			for i, id := range ids {
				binary.LittleEndian.PutUint32(idBytes[4*i:], id)
			}
			t.Logf("%s/%d ids_sha=%x out_sha=%x out_len=%d",
				tc.name, n, sha256.Sum256(idBytes), sha256.Sum256(out), len(out))
		}
	}
}

var benchSink int

func BenchmarkAcceptedTokenArray(b *testing.B) {
	render := benchRenderStep(b)
	ctx := context.Background()
	for _, tc := range []struct{ name, path, field string }{
		{"completions", reqcommon.PathCompletions, reqcommon.FieldPrompt},
		{"generate", reqcommon.PathVLLMGenerate, "token_ids"},
	} {
		for _, n := range []int{128, 4096, 32768} {
			raw := buildBenchBody(tc.field, n)
			b.Run(fmt.Sprintf("%s/%d", tc.name, n), func(b *testing.B) {
				ids, out, err := runBenchPipeline(ctx, render, tc.path, raw)
				if err != nil {
					b.Fatal(err)
				}
				if len(ids) != n || len(out) == 0 {
					b.Fatalf("ids=%d out=%d", len(ids), len(out))
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					body, err := decodeRequestBody(raw)
					if err != nil {
						b.Fatal(err)
					}
					rc := &pipeline.RequestContext{OriginalPath: tc.path, Body: body}
					if err := render.Execute(ctx, rc); err != nil {
						b.Fatal(err)
					}
					out, err := reqcommon.MarshalRequestBody(rc.Body)
					if err != nil {
						b.Fatal(err)
					}
					benchSink += len(rc.TokenIDs) + len(out)
				}
			})
		}
	}
}
