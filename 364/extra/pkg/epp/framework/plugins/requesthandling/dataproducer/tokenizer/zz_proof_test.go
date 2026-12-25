package tokenizer

import (
	"context"
	"fmt"
	"strings"
	"testing"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/kvcache/tokenization"
	tokenizerTypes "github.com/llm-d/llm-d-router/pkg/kvcache/tokenization/types"
)

func TestZZProof(t *testing.T) {
	const rt = `{"type":"reasoning","content":[{"type":"reasoning_text","text":"a"}]}`
	const it = `{"role":"user","content":[{"type":"input_text","text":"b"}]}`
	msg := func(parts string) string { return `{"role":"user","content":` + parts + `}` }
	rs := func(parts string) string { return `{"type":"reasoning","content":` + parts + `}` }
	type c struct{ name, input, extra string }
	var cases []c
	for _, p := range [][2]string{{"absent", ""}, {"null", `,"previous_response_id":null`}, {"empty", `,"previous_response_id":""`}, {"set", `,"previous_response_id":"resp_1"`}, {"number", `,"previous_response_id":5`}} {
		cases = append(cases, c{"prev_" + p[0] + "/reasoning_text", "[" + rt + "]", p[1]}, c{"prev_" + p[0] + "/input_text", "[" + it + "]", p[1]})
	}
	cases = append(cases,
		c{"rt+input_text", "[" + rt + "," + it + "]", ""},
		c{"rt+input_text_same_item", "[" + rs(`[{"type":"reasoning_text","text":"a"},{"type":"input_text","text":"b"}]`) + "]", ""},
		c{"rt+input_image", "[" + rt + "," + msg(`[{"type":"input_image","image_url":"u"}]`) + "]", ""},
		c{"image+rt(order)", "[" + msg(`[{"type":"input_image","image_url":"u"}]`) + "," + rt + "]", ""},
		c{"rt+input_file", "[" + rt + "," + msg(`[{"type":"input_file","file_id":"f"}]`) + "]", ""},
		c{"rt+input_audio", "[" + rt + "," + msg(`[{"type":"input_audio"}]`) + "]", ""},
		c{"rt+unknown", "[" + rt + "," + msg(`[{"type":"zzz"}]`) + "]", ""},
		c{"rt+untyped_part", "[" + rt + "," + msg(`[{"image_url":"u"}]`) + "]", ""},
		c{"rt+part_type_number", "[" + rt + "," + msg(`[{"type":5}]`) + "]", ""},
		c{"rt+part_not_object", "[" + rt + "," + msg(`["x",5,null]`) + "]", ""},
		c{"rt+image_in_output", "[" + rt + `,{"type":"function_call_output","call_id":"1","output":[{"type":"input_image","image_url":"u"}]}]`, ""},
		c{"rt+rt_in_function_output", "[" + rt + `,{"type":"function_call_output","call_id":"1","output":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"rt_untyped_item", `[{"content":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"rt_item_type_number", `[{"type":5,"content":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"RT_wrong_case", "[" + rs(`[{"type":"Reasoning_Text","text":"a"}]`) + "]", ""},
		c{"rt_missing_text", "[" + rs(`[{"type":"reasoning_text"}]`) + "]", ""},
		c{"reasoning_empty_content", "[" + rs(`[]`) + "," + it + "]", ""},
		c{"reasoning_null_content", "[" + rs(`null`) + "," + it + "]", ""},
		c{"reasoning_string_content", "[" + rs(`"s"`) + "]", ""},
		c{"reasoning_object_content", "[" + rs(`{"type":"input_image"}`) + "]", ""},
		c{"empty_input", `[]`, ""},
		c{"string_input", `"hello"`, ""},
		c{"rt+non_object_item", `[5,null,"x",` + rt + "]", ""},
		c{"encrypted_false", `[{"type":"reasoning","encrypted_content":false,"content":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"encrypted_emptyarray", `[{"type":"reasoning","encrypted_content":[],"content":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"encrypted_number", `[{"type":"reasoning","encrypted_content":0,"content":[{"type":"reasoning_text","text":"a"}]}]`, ""},
		c{"encrypted_no_rt", `[{"type":"reasoning","encrypted_content":"x"},` + it + "]", ""},
		c{"conversation_set", "[" + rt + "]", `,"conversation":"conv_1"`},
		c{"echo_true", "[" + rt + "]", `,"echo":true`},
		c{"echo_string", "[" + rt + "]", `,"echo":"true"`},
		c{"rpt_zero", "[" + rt + "]", `,"return_prompt_text":0`},
		c{"input_text+rpt", "[" + it + "]", `,"return_prompt_text":true`},
	)
	var out strings.Builder
	for _, tc := range cases {
		body := `{"model":"m","input":` + tc.input + `,"kv_transfer_params":{"prompt_token_ids":[3,4]}` + tc.extra + `}`
		res, err := openai.NewOpenAIParser().ParseRequest(context.Background(), []byte(body), map[string]string{":path": "/v1/responses"})
		if err != nil {
			fmt.Fprintf(&out, "%-34s parse error: %v\n", tc.name, err)
			continue
		}
		if res.Body.Responses == nil {
			t.Fatalf("%s: not parsed as responses", tc.name)
		}
		mock := &mockTokenizer{
			renderFunc: func(fwkrequest.RequestPayload) ([][]uint32, [][]tokenizerTypes.Offset, error) {
				return [][]uint32{{42}}, nil, nil
			},
			renderChatFunc: func(fwkrequest.RequestPayload) ([]uint32, *tokenization.MultiModalFeatures, error) {
				return []uint32{42}, nil, nil
			},
		}
		req := &scheduling.InferenceRequest{Body: res.Body}
		err = newTestPlugin(mock).Produce(context.Background(), req, nil)
		got := "no tokens"
		if tp := req.Body.TokenizedRequest; tp != nil && len(tp.Prompts) > 0 {
			got = fmt.Sprint(tp.Prompts[0].TokenIDs)
		}
		fmt.Fprintf(&out, "%-34s %s err=%v\n", tc.name, got, err)
	}
	t.Log("\n" + out.String())
}
