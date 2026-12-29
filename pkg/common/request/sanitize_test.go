/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package request

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsTokenArrayCompletionsPromptDecodedValues(t *testing.T) {
	cases := []struct {
		name   string
		prompt any
		want   bool
	}{
		{name: "string prompt", prompt: "hello", want: false},
		{name: "string array", prompt: []any{"a", "b"}, want: false},
		{name: "empty array", prompt: []any{}, want: false},
		{name: "nil", prompt: nil, want: false},
		{name: "single token array float64", prompt: []any{float64(1), float64(2)}, want: true},
		{name: "single token array json.Number", prompt: []any{json.Number("1"), json.Number("2")}, want: true},
		{name: "batch token arrays", prompt: []any{[]any{json.Number("1")}, []any{json.Number("2"), json.Number("3")}}, want: true},
		{name: "batch with empty inner array", prompt: []any{[]any{json.Number("1")}, []any{}}, want: false},
		{name: "mixed int and string", prompt: []any{json.Number("1"), "a"}, want: false},
		{name: "negative int", prompt: []any{json.Number("-1")}, want: false},
		{name: "non-integer float", prompt: []any{float64(1.5)}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isTokenArrayCompletionsPrompt(tc.prompt))
		})
	}
}

func TestIsExternalTextRoute(t *testing.T) {
	require.True(t, IsExternalTextRoute(APITypeChatCompletions, nil))
	require.True(t, IsExternalTextRoute(APITypeMessages, nil))
	require.True(t, IsExternalTextRoute(APITypeResponses, nil))
	require.True(t, IsExternalTextRoute(APITypeCompletions, "hello"))
	require.True(t, IsExternalTextRoute(APITypeCompletions, []any{"a", "b"}))
	require.False(t, IsExternalTextRoute(APITypeCompletions, []any{json.Number("1"), json.Number("2")}))
	require.False(t, IsExternalTextRoute(APITypeVLLMGenerate, nil))
	require.False(t, IsExternalTextRoute(APITypeSGLangGenerate, nil))
	require.False(t, IsExternalTextRoute(APITypeAudioSpeech, nil))
}

func TestFindAndStripExternalTextFields(t *testing.T) {
	clean := map[string]any{"model": "m", "messages": []any{}}
	require.Nil(t, FindExternalTextFields(clean))
	require.Nil(t, StripExternalTextFields(clean))
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = FindExternalTextFields(clean)
		_ = StripExternalTextFields(clean)
	}))

	dirty := map[string]any{
		"model":                     "m",
		"prompt_token_ids":          []any{1, 2},
		"prompt_render_fingerprint": "fp1",
		"render_fingerprint":        "fp2",
		"kv_transfer_params":        map[string]any{"prompt_token_ids": []any{3}},
		"ec_transfer_params":        map[string]any{"image": []any{}},
		"input_ids":                 []any{4, 5},
		"bootstrap_host":            "10.0.0.66",
		"bootstrap_port":            8998,
		"bootstrap_room":            7,
		"routed_dp_rank":            9,
		"data_parallel_rank":        8,
		"disagg_prefill_dp_rank":    3,
	}
	wantFields := []string{
		FieldPromptTokenIDs,
		FieldPromptRenderFingerprint,
		FieldRenderFingerprint,
		FieldKVTransferParams,
		FieldECTransferParams,
		FieldInputIDs,
		FieldBootstrapHost,
		FieldBootstrapPort,
		FieldBootstrapRoom,
		FieldRoutedDPRank,
		FieldDataParallelRank,
		FieldDisaggPrefillDPRank,
	}
	require.Equal(t, wantFields, FindExternalTextFields(dirty))
	require.Len(t, dirty, 13, "FindExternalTextFields must not mutate the map")

	stripped := StripExternalTextFields(dirty)
	require.Equal(t, wantFields, stripped)
	require.Equal(t, map[string]any{"model": "m"}, dirty)
}

func TestTransferParams(t *testing.T) {
	const kv = `{"do_remote_prefill":true}`
	tests := []struct {
		name string
		// body builds a new request body: Strip edits decoded objects in place.
		body      func() map[string]any
		wantNames []string
		wantBody  string
	}{
		{
			name: "decoded_vllm_xargs",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": map[string]any{"kv_transfer_params": map[string]any{"do_remote_prefill": true}, "k": "v"}}
			},
			wantNames: []string{"vllm_xargs.kv_transfer_params"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_vllm_xargs",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": json.RawMessage(`{"kv_transfer_params":` + kv + `,"k":"v"}`)}
			},
			wantNames: []string{"vllm_xargs.kv_transfer_params"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "decoded_sampling_params_extra_args",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "sampling_params": map[string]any{
					"max_tokens": 4,
					"extra_args": map[string]any{"kv_transfer_params": map[string]any{"do_remote_decode": true}, "k": "v"},
				}}
			},
			wantNames: []string{"sampling_params.extra_args.kv_transfer_params"},
			wantBody:  `{"token_ids":[1],"sampling_params":{"max_tokens":4,"extra_args":{"k":"v"}}}`,
		},
		{
			name: "raw_sampling_params_extra_args",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "sampling_params": json.RawMessage(
					`{"max_tokens":4,"extra_args":{"kv_transfer_params":` + kv + `,"k":"v"}}`)}
			},
			wantNames: []string{"sampling_params.extra_args.kv_transfer_params"},
			wantBody:  `{"token_ids":[1],"sampling_params":{"max_tokens":4,"extra_args":{"k":"v"}}}`,
		},
		{
			name: "decoded_sampling_params_with_raw_vllm_xargs",
			body: func() map[string]any {
				return map[string]any{"sampling_params": map[string]any{
					"max_tokens": 4,
					"vllm_xargs": json.RawMessage(`{"kv_transfer_params":` + kv + `}`),
				}}
			},
			wantNames: []string{"sampling_params.vllm_xargs.kv_transfer_params"},
			wantBody:  `{"sampling_params":{"max_tokens":4,"vllm_xargs":{}}}`,
		},
		{
			name: "decoded_vllm_xargs_ec_transfer_params",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": map[string]any{"ec_transfer_params": map[string]any{"image": []any{}}, "k": "v"}}
			},
			wantNames: []string{"vllm_xargs.ec_transfer_params"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_sampling_params_extra_args_ec_transfer_params",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "sampling_params": json.RawMessage(
					`{"max_tokens":4,"extra_args":{"ec_transfer_params":{"image":[]},"k":"v"}}`)}
			},
			wantNames: []string{"sampling_params.extra_args.ec_transfer_params"},
			wantBody:  `{"token_ids":[1],"sampling_params":{"max_tokens":4,"extra_args":{"k":"v"}}}`,
		},
		{
			name: "top_level_ec_transfer_params",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "ec_transfer_params": map[string]any{"image": []any{}}}
			},
			wantNames: []string{"ec_transfer_params"},
			wantBody:  `{"token_ids":[1]}`,
		},
		{
			name: "top_level_sglang_bootstrap_fields",
			body: func() map[string]any {
				return map[string]any{"input_ids": []any{1}, "bootstrap_host": "10.0.0.66", "bootstrap_port": 8998, "bootstrap_room": 7}
			},
			wantNames: []string{"bootstrap_host", "bootstrap_port", "bootstrap_room"},
			wantBody:  `{"input_ids":[1]}`,
		},
		{
			name: "top_level_sglang_dp_rank_fields",
			body: func() map[string]any {
				return map[string]any{"input_ids": []any{1}, "routed_dp_rank": 9, "data_parallel_rank": 8, "disagg_prefill_dp_rank": 3}
			},
			wantNames: []string{"routed_dp_rank", "data_parallel_rank", "disagg_prefill_dp_rank"},
			wantBody:  `{"input_ids":[1]}`,
		},
		{
			name: "decoded_vllm_xargs_kv_cache_report_mode",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": map[string]any{"kv_cache_report_mode": "full", "k": "v"}}
			},
			wantNames: []string{"vllm_xargs.kv_cache_report_mode"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_vllm_xargs_kv_cache_report_mode",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": json.RawMessage(`{"kv_cache_report_mode":"full","k":"v"}`)}
			},
			wantNames: []string{"vllm_xargs.kv_cache_report_mode"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_vllm_xargs_kv_cache_report_mode_escaped_key",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": json.RawMessage("{\"kv_cache_re\\u0070ort_mode\":\"full\",\"k\":\"v\"}")}
			},
			wantNames: []string{"vllm_xargs.kv_cache_report_mode"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_vllm_xargs_kv_cache_report_mode_duplicate_key",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": json.RawMessage(`{"kv_cache_report_mode":"default","kv_cache_report_mode":"full","k":"v"}`)}
			},
			wantNames: []string{"vllm_xargs.kv_cache_report_mode"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "decoded_sampling_params_extra_args_kv_cache_report_mode",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "sampling_params": map[string]any{
					"max_tokens": 4,
					"extra_args": map[string]any{"kv_cache_report_mode": "full", "k": "v"},
				}}
			},
			wantNames: []string{"sampling_params.extra_args.kv_cache_report_mode"},
			wantBody:  `{"token_ids":[1],"sampling_params":{"max_tokens":4,"extra_args":{"k":"v"}}}`,
		},
		{
			name: "raw_sampling_params_extra_args_kv_cache_report_mode",
			body: func() map[string]any {
				return map[string]any{"token_ids": []any{1}, "sampling_params": json.RawMessage(
					`{"max_tokens":4,"extra_args":{"kv_cache_report_mode":"full","k":"v"}}`)}
			},
			wantNames: []string{"sampling_params.extra_args.kv_cache_report_mode"},
			wantBody:  `{"token_ids":[1],"sampling_params":{"max_tokens":4,"extra_args":{"k":"v"}}}`,
		},
		{
			name: "decoded_sampling_params_with_raw_vllm_xargs_kv_cache_report_mode",
			body: func() map[string]any {
				return map[string]any{"sampling_params": map[string]any{
					"max_tokens": 4,
					"vllm_xargs": json.RawMessage(`{"kv_cache_report_mode":"full"}`),
				}}
			},
			wantNames: []string{"sampling_params.vllm_xargs.kv_cache_report_mode"},
			wantBody:  `{"sampling_params":{"max_tokens":4,"vllm_xargs":{}}}`,
		},
		{
			name: "every_copy_and_the_top_level",
			body: func() map[string]any {
				return map[string]any{
					"kv_transfer_params": map[string]any{"do_remote_prefill": true},
					"ec_transfer_params": map[string]any{"image": []any{}},
					"vllm_xargs":         json.RawMessage(`{"kv_transfer_params":` + kv + `,"ec_transfer_params":{},"kv_cache_report_mode":"full"}`),
					"sampling_params": map[string]any{
						"extra_args": map[string]any{"kv_transfer_params": 1, "ec_transfer_params": 1, "kv_cache_report_mode": "full"},
						"vllm_xargs": map[string]any{"kv_transfer_params": 2, "ec_transfer_params": 2, "kv_cache_report_mode": "full"},
					},
				}
			},
			wantNames: []string{
				"kv_transfer_params",
				"ec_transfer_params",
				"vllm_xargs.kv_transfer_params",
				"vllm_xargs.ec_transfer_params",
				"vllm_xargs.kv_cache_report_mode",
				"sampling_params.extra_args.kv_transfer_params",
				"sampling_params.extra_args.ec_transfer_params",
				"sampling_params.extra_args.kv_cache_report_mode",
				"sampling_params.vllm_xargs.kv_transfer_params",
				"sampling_params.vllm_xargs.ec_transfer_params",
				"sampling_params.vllm_xargs.kv_cache_report_mode",
			},
			wantBody: `{"vllm_xargs":{},"sampling_params":{"extra_args":{},"vllm_xargs":{}}}`,
		},
		{
			name: "raw_vllm_xargs_with_an_escaped_key",
			body: func() map[string]any {
				return map[string]any{"model": "m", "vllm_xargs": json.RawMessage(`{"kv_transfer_\u0070arams":` + kv + `,"k":"v"}`)}
			},
			wantNames: []string{"vllm_xargs.kv_transfer_params"},
			wantBody:  `{"model":"m","vllm_xargs":{"k":"v"}}`,
		},
		{
			name: "raw_parent_with_an_escape_and_without_the_field",
			body: func() map[string]any {
				return map[string]any{"sampling_params": json.RawMessage(`{"stop":["\n\n"],"extra_args":{"k":"v"}}`)}
			},
			wantBody: `{"sampling_params":{"stop":["\n\n"],"extra_args":{"k":"v"}}}`,
		},
		{
			name: "parents_without_the_field",
			body: func() map[string]any {
				return map[string]any{
					"vllm_xargs":      json.RawMessage(`{"k":"v"}`),
					"sampling_params": map[string]any{"extra_args": map[string]any{"k": "v"}, "vllm_xargs": json.RawMessage(`{"k":"v"}`)},
				}
			},
			wantBody: `{"vllm_xargs":{"k":"v"},"sampling_params":{"extra_args":{"k":"v"},"vllm_xargs":{"k":"v"}}}`,
		},
		{
			name: "parents_that_are_not_objects",
			body: func() map[string]any {
				return map[string]any{
					"vllm_xargs":      json.RawMessage(`["kv_transfer_params"]`),
					"sampling_params": map[string]any{"extra_args": "kv_transfer_params", "vllm_xargs": json.RawMessage(`null`)},
				}
			},
			wantBody: `{"vllm_xargs":["kv_transfer_params"],"sampling_params":{"extra_args":"kv_transfer_params","vllm_xargs":null}}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			unchanged, err := json.Marshal(tc.body())
			require.NoError(t, err)

			found := tc.body()
			require.Equal(t, tc.wantNames, FindTransferParams(found))
			afterFind, err := json.Marshal(found)
			require.NoError(t, err)
			require.JSONEq(t, string(unchanged), string(afterFind), "FindTransferParams must not change the body")

			stripped := tc.body()
			require.Equal(t, tc.wantNames, StripTransferParams(stripped))
			afterStrip, err := json.Marshal(stripped)
			require.NoError(t, err)
			require.JSONEq(t, tc.wantBody, string(afterStrip))
			require.Nil(t, FindTransferParams(stripped))
		})
	}
}

func TestExternalTextFieldsIncludeNestedTransferParams(t *testing.T) {
	newBody := func() map[string]any {
		return map[string]any{
			"model":            "m",
			"prompt_token_ids": []any{1, 2},
			"vllm_xargs":       json.RawMessage(`{"kv_transfer_params":{"do_remote_prefill":true},"ec_transfer_params":{},"kv_cache_report_mode":"full","k":"v"}`),
		}
	}
	want := []string{FieldPromptTokenIDs, "vllm_xargs.kv_transfer_params", "vllm_xargs.ec_transfer_params", "vllm_xargs.kv_cache_report_mode"}

	require.Equal(t, want, FindExternalTextFields(newBody()))

	body := newBody()
	require.Equal(t, want, StripExternalTextFields(body))
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	require.JSONEq(t, `{"model":"m","vllm_xargs":{"k":"v"}}`, string(encoded))
}

// The EPP keeps nested objects raw, and most requests carry sampling_params or
// vllm_xargs without kv_transfer_params. The check of such a request must not
// decode those objects.
func TestFindTransferParamsDoesNotDecodeCleanRawObjects(t *testing.T) {
	clean := map[string]any{
		"token_ids":       json.RawMessage(`[1,2,3]`),
		"vllm_xargs":      json.RawMessage(`{"k":"v"}`),
		"sampling_params": json.RawMessage(`{"max_tokens":4,"extra_args":{"k":"v"},"vllm_xargs":{"k":"v"}}`),
	}

	require.Nil(t, FindTransferParams(clean))
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = FindTransferParams(clean)
		_ = FindExternalTextFields(clean)
	}))
}

func TestFindTransferParamsSkipsCleanNonUnicodeEscapes(t *testing.T) {
	body := map[string]any{
		FieldVLLMXArgs:      json.RawMessage(`{"label":"line\nbreak","path":"one\/two"}`),
		FieldSamplingParams: json.RawMessage(`{"extra_args":{"label":"a\"b"}}`),
	}
	require.Nil(t, FindTransferParams(body))
	require.Zero(t, testing.AllocsPerRun(100, func() {
		FindTransferParams(body)
	}))
}

func TestBodyFieldsSanitizationPolicy(t *testing.T) {
	require.NoError(t, BodyFieldsSanitizationPolicy("").Validate())
	require.NoError(t, BodyFieldsSanitizationPolicyStrip.Validate())
	require.NoError(t, BodyFieldsSanitizationPolicyReject.Validate())
	require.NoError(t, BodyFieldsSanitizationPolicyTrustCaller.Validate())
	require.Error(t, BodyFieldsSanitizationPolicy("allow").Validate())

	require.Equal(t, BodyFieldsSanitizationPolicyStrip, BodyFieldsSanitizationPolicy("").Effective())
	require.Equal(t, BodyFieldsSanitizationPolicyStrip, BodyFieldsSanitizationPolicyStrip.Effective())
	require.Equal(t, BodyFieldsSanitizationPolicyReject, BodyFieldsSanitizationPolicyReject.Effective())
	require.Equal(t, BodyFieldsSanitizationPolicyTrustCaller, BodyFieldsSanitizationPolicyTrustCaller.Effective())
}

func TestStripTransferParamsPreservesRawJSON(t *testing.T) {
	tests := []struct {
		name, field, input, output string
		wantFields                 []string
	}{
		{
			name: "duplicate_leaf", field: FieldVLLMXArgs,
			input:      ` {"kv_transfer_params":{},"\u006bv_transfer_params":null,"n":9007199254740993} `,
			output:     `{"n":9007199254740993}`,
			wantFields: []string{"vllm_xargs.kv_transfer_params"},
		},
		{
			name: "last_duplicate_container_has_transfer_fields", field: FieldSamplingParams,
			input:  `{"extra_args":null,"extra\u005fargs":{"ec_transfer_params":{},"kv_transfer_params":{}},"vllm_xargs":{"kv_cache_report_mod\u0065":"full"}}`,
			output: `{"extra_args":{},"vllm_xargs":{}}`,
			wantFields: []string{
				"sampling_params.extra_args.kv_transfer_params",
				"sampling_params.extra_args.ec_transfer_params",
				"sampling_params.vllm_xargs.kv_cache_report_mode",
			},
		},
		{
			name: "last_duplicate_container_is_clean", field: FieldSamplingParams,
			input: ` {"extra_args":{"ec_transfer_params":{}},"extra\u005fargs":{"note":"clean"}} `,
		},
		{
			name: "malformed_child", field: FieldSamplingParams,
			input: `{"extra_args":{"kv_transfer_params":}}`,
		},
		{
			name: "nested_values_are_outside_policy", field: FieldSamplingParams,
			input: ` {"extra_args":{"keep":{"kv_transfer_params":1}},"vllm_xargs":[{"ec_transfer_params":2}]} `,
		},
		{
			name: "untouched_child_keeps_duplicate_keys", field: FieldSamplingParams,
			input:      `{"extra_args":{"kv_transfer_params":true},"vllm_xargs":{ "hint":1, "hint":2, "path":"one\/two" }}`,
			output:     `{"extra_args":{},"vllm_xargs":{"hint":1,"hint":2,"path":"one\/two"}}`,
			wantFields: []string{"sampling_params.extra_args.kv_transfer_params"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := map[string]any{tt.field: json.RawMessage(tt.input)}
			require.Equal(t, tt.wantFields, FindTransferParams(body))
			require.Equal(t, json.RawMessage(tt.input), body[tt.field])

			want := tt.output
			if want == "" {
				want = tt.input
			}
			require.Equal(t, tt.wantFields, StripTransferParams(body))
			require.Equal(t, json.RawMessage(want), body[tt.field])
			require.Empty(t, FindTransferParams(body))
		})
	}
}

func BenchmarkNestedTransferParams(b *testing.B) {
	const clean = `{"max_tokens":24,"extra_args":{"session_id":"abc"},"vllm_xargs":{"q":1}}`
	const escaped = `{"max_tokens":24,"extra_args":{"session_id":"abc\/def"},"vllm_xargs":{"q":"r\ns"}}`
	const unicode = `{"extra_args":{"session_id":"a\u0062c"},"vllm_xargs":{"q":1}}`
	const dirty = `{"extra_args":{"kv_transfer_params":{},"session_id":"abc","ec_transfer_params":{}},"vllm_xargs":{"kv_cache_report_mode":"full","q":1}}`
	const dirtyTop = `{"kv_transfer_params":{},"ec_transfer_params":{},"kv_cache_report_mode":"full","q":1}`
	const keyInValue = `{"extra_args":{"session_id":"ec_transfer_params"},"vllm_xargs":{"q":1}}`

	tests := []struct {
		name, field, raw string
		sanitize         func(map[string]any) []string
	}{
		{"find_clean", FieldSamplingParams, clean, FindTransferParams},
		{"find_clean_escaped", FieldSamplingParams, escaped, FindTransferParams},
		{"find_clean_unicode", FieldSamplingParams, unicode, FindTransferParams},
		{"find_dirty", FieldSamplingParams, dirty, FindTransferParams},
		{"strip_dirty", FieldSamplingParams, dirty, StripTransferParams},
		{"strip_dirty_top_level", FieldVLLMXArgs, dirtyTop, StripTransferParams},
		{"strip_clean_key_in_value", FieldSamplingParams, keyInValue, StripTransferParams},
	}
	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			var input any = json.RawMessage(tt.raw)
			body := map[string]any{tt.field: input}
			b.ReportAllocs()
			for b.Loop() {
				body[tt.field] = input
				tt.sanitize(body)
			}
		})
	}
}
