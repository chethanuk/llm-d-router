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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
)

const fieldTokenIDs = "token_ids"

// ParseTokenIDs converts a JSON-decoded array of numbers into token IDs.
// Each element is read by NonNegativeInt and must also be at most MaxUint32;
// the error names the offending index.
func ParseTokenIDs(values []any) ([]uint32, error) {
	ids := make([]uint32, len(values))
	for i, v := range values {
		n, err := NonNegativeInt(v)
		if err != nil {
			return nil, fmt.Errorf("token id at index %d: %w", i, err)
		}
		// int64 keeps the comparison compilable where int is 32 bits.
		if int64(n) > math.MaxUint32 {
			return nil, fmt.Errorf("token id at index %d is above the uint32 range: %d", i, n)
		}
		ids[i] = uint32(n) //#nosec G115 -- guarded by [0, MaxUint32] above
	}
	return ids, nil
}

// TokenArray is a non-empty flat JSON array of token IDs kept as its source
// bytes, so that a length limit applies before the IDs are allocated. It
// marshals to the same bytes as the []any decoding of the array.
type TokenArray struct {
	raw json.RawMessage
	n   int
}

// newTokenArray returns false for any other value, including an array with an
// invalid element, so that the generic decoding reports it.
func newTokenArray(raw json.RawMessage) (TokenArray, bool) {
	a := TokenArray{raw: raw}
	ok := walkTokenIDs(raw, func(uint32) { a.n++ })
	return a, ok && a.n > 0
}

// Len returns the number of token IDs.
func (a TokenArray) Len() int { return a.n }

// IDs allocates and returns the token IDs.
func (a TokenArray) IDs() []uint32 {
	// A non-empty array has one fewer comma than IDs. CodeQL reports a.n as an unbounded allocation size.
	ids := make([]uint32, 0, bytes.Count(a.raw, []byte{','})+1)
	walkTokenIDs(a.raw, func(id uint32) { ids = append(ids, id) })
	return ids
}

// MarshalJSON implements json.Marshaler. It writes the IDs from the source
// bytes, so a body can be marshaled before the length limit is checked.
func (a TokenArray) MarshalJSON() ([]byte, error) {
	out := append(make([]byte, 0, len(a.raw)), '[')
	walkTokenIDs(a.raw, func(id uint32) {
		out = append(strconv.AppendUint(out, uint64(id), 10), ',')
	})
	if a.n == 0 {
		return append(out, ']'), nil
	}
	out[len(out)-1] = ']'
	return out, nil
}

var errNotTokenID = errors.New("not a token id")

// maxTokenIDBytes is the longest element that the compiler converts to a string
// on the stack. A longer one would cost an allocation per walk.
const maxTokenIDBytes = 32

// walkTokenIDs calls fn for each element of raw and reports whether raw is an
// array of integers in the uint32 range. A leading '-' is refused, which leaves
// -0 to the generic decoding. So is an element over maxTokenIDBytes.
func walkTokenIDs(raw json.RawMessage, fn func(uint32)) bool {
	ok, err := VisitJSONArrayElements(raw, func(elem json.RawMessage) error {
		if elem[0] < '0' || elem[0] > '9' || len(elem) > maxTokenIDBytes {
			return errNotTokenID
		}
		f, err := strconv.ParseFloat(string(elem), 64)
		if err != nil || f != math.Trunc(f) || f > math.MaxUint32 {
			return errNotTokenID
		}
		fn(uint32(f)) //#nosec G115 -- guarded by [0, MaxUint32] above
		return nil
	})
	return ok && err == nil
}
