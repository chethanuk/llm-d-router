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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeRequestBodyWithTokenArrays_MatchesGenericDecoding(t *testing.T) {
	inspected := map[string]struct{}{FieldPrompt: {}, "token_ids": {}}
	for _, tc := range []struct {
		name  string
		body  string
		array bool
	}{
		{"integers", `{"prompt":[0,1,4294967295]}`, true},
		{"integral_floats", `{"prompt":[ 1.0 , 2e0 ]}`, true},
		{"token_ids", `{"token_ids":[1,2]}`, true},
		{"longer_than_source", `{"prompt":[4e9,0]}`, true},
		{"32_byte_element", `{"prompt":[1.` + strings.Repeat("0", 30) + `]}`, true},
		{"33_byte_element", `{"prompt":[1.` + strings.Repeat("0", 31) + `]}`, false},
		{"overridden_invalid_duplicate", `{"prompt":1e999,"prompt":[1]}`, true},
		{"empty", `{"prompt":[]}`, false},
		{"string", `{"prompt":"hi"}`, false},
		{"negative_zero", `{"prompt":[-0]}`, false},
		{"negative", `{"prompt":[-1]}`, false},
		{"fraction", `{"prompt":[1.5]}`, false},
		{"above_uint32", `{"prompt":[4294967296]}`, false},
		{"mixed", `{"prompt":[1,"a"]}`, false},
		{"batched", `{"prompt":[[1],[2]]}`, false},
		{"overflow", `{"prompt":[1e999]}`, false},
		{"malformed", `{"prompt":[01]}`, false},
		{"trailing_comma", `{"prompt":[1,]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := DecodeRequestBody([]byte(tc.body), inspected)
			got, gotErr := DecodeRequestBodyWithTokenArrays([]byte(tc.body), inspected)
			if wantErr != nil {
				require.EqualError(t, gotErr, wantErr.Error())
				return
			}
			require.NoError(t, gotErr)

			value := got[FieldPrompt]
			if value == nil {
				value = got["token_ids"]
			}
			a, isArray := value.(TokenArray)
			require.Equal(t, tc.array, isArray)
			if isArray {
				require.Len(t, a.IDs(), a.Len())
			}

			wantBytes, err := MarshalRequestBody(want)
			require.NoError(t, err)
			gotBytes, err := MarshalRequestBody(got)
			require.NoError(t, err)
			require.Equal(t, string(wantBytes), string(gotBytes))
			require.Equal(t, IsExternalTextRoute(APITypeCompletions, want[FieldPrompt]),
				IsExternalTextRoute(APITypeCompletions, got[FieldPrompt]))
		})
	}
}

func TestTokenArray_MarshalJSONDoesNotBuildIDs(t *testing.T) {
	elem := "1." + strings.Repeat("0", maxTokenIDBytes-2)
	a, ok := newTokenArray(json.RawMessage("[" + strings.Repeat(elem+",", 4095) + elem + "]"))
	require.True(t, ok)
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := a.MarshalJSON(); err != nil {
			t.Fatal(err)
		}
	})
	// The output buffer is the only allocation.
	require.LessOrEqual(t, allocs, 1.0)
}
