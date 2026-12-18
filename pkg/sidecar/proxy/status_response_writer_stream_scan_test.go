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

package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
)

// readerFromRecorder is a recorder that, like net/http's response, can be fed
// with ReadFrom, and counts the ReadFrom calls that reach it.
type readerFromRecorder struct {
	*httptest.ResponseRecorder
	readFromCalls int
}

func (r *readerFromRecorder) ReadFrom(src io.Reader) (int64, error) {
	r.readFromCalls++
	return io.Copy(struct{ io.Writer }{r.ResponseRecorder}, src)
}

// The event-stream scan frames whole lines across writes, the way the EPP does.
func TestCaptureStreamStatusEventStreamError(t *testing.T) {
	oversized := "data: " + strings.Repeat("x", reqcommon.MaxSSELineBytes) + "\n\n"
	oversizedError := `data: {"error":{"code":500,"pad":"` + strings.Repeat("x", reqcommon.MaxSSELineBytes) + "\"}}\n\n"
	half := len(oversizedError) / 2
	errorPrefix, errorSuffix := `data: {"error":{"code":500,"pad":"`, `"}}`
	errorAtCap := errorPrefix + strings.Repeat("x", reqcommon.MaxSSELineBytes-len(errorPrefix)-len(errorSuffix)) + errorSuffix + "\n\n"
	for _, tt := range []struct {
		name       string
		writes     []string
		readFrom   bool
		wantFailed bool
	}{
		{
			name:       "last_line_without_trailing_newline",
			writes:     []string{sseRoleChunk, strings.TrimSuffix(sseErrorEvent, "\n\n")},
			wantFailed: true,
		},
		{
			name:       "error_event_one_byte_per_write",
			writes:     strings.Split(sseRoleChunk+sseErrorEvent, ""),
			wantFailed: true,
		},
		{
			name:       "error_event_after_an_oversized_line_split_across_writes",
			writes:     []string{oversized[:len(oversized)-4], oversized[len(oversized)-4:], sseErrorEvent},
			wantFailed: true,
		},
		{
			name:       "error_event_after_one_oversized_write_without_newline",
			writes:     []string{oversized[:len(oversized)-2], "\n\n", sseErrorEvent},
			wantFailed: true,
		},
		{
			// A partial line is held only up to 4 MiB, the EPP's line cap; past it
			// the line is dropped unclassified, as the EPP drops it.
			name:       "error_line_that_overflows_the_carry_is_dropped",
			writes:     []string{oversizedError[:len(oversizedError)-4], oversizedError[len(oversizedError)-4:], sseDone},
			wantFailed: false,
		},
		{
			// Each half fits the cap; the line only passes it once completed.
			name:       "error_line_over_the_cap_only_with_its_carry_is_dropped",
			writes:     []string{oversizedError[:half], oversizedError[half:], sseDone},
			wantFailed: false,
		},
		{
			// The second write is under the cap alone but not with the carry.
			name:       "error_line_whose_second_write_overflows_the_carry_is_dropped",
			writes:     []string{oversizedError[:half], oversizedError[half : len(oversizedError)-4], oversizedError[len(oversizedError)-4:], sseDone},
			wantFailed: false,
		},
		{
			name:       "error_line_exactly_at_the_cap_is_classified",
			writes:     []string{errorAtCap[:half], errorAtCap[half:]},
			wantFailed: true,
		},
		{
			name:       "error_line_over_the_cap_in_one_write_is_dropped",
			writes:     []string{oversizedError, sseDone},
			wantFailed: false,
		},
		{
			name:       "error_event_delivered_through_readfrom",
			writes:     []string{sseRoleChunk + sseErrorEvent},
			readFrom:   true,
			wantFailed: true,
		},
		{
			name:       "normal_stream_delivered_through_readfrom",
			writes:     []string{sseRoleChunk + sseDone},
			readFrom:   true,
			wantFailed: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			w, status := captureStreamStatus(&readerFromRecorder{ResponseRecorder: rec})
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			for _, chunk := range tt.writes {
				var err error
				if tt.readFrom {
					_, err = w.(io.ReaderFrom).ReadFrom(strings.NewReader(chunk))
				} else {
					_, err = io.WriteString(w, chunk)
				}
				require.NoError(t, err)
			}
			assert.Equal(t, strings.Join(tt.writes, ""), rec.Body.String(), "client bytes must pass through unchanged")
			assert.Equal(t, tt.wantFailed, status.streamFailed())
		})
	}
}

// discardResponseWriter drops the body, so a test can count the allocations
// the status capture makes on its own.
type discardResponseWriter struct{ header http.Header }

func (d discardResponseWriter) Header() http.Header       { return d.header }
func (discardResponseWriter) Write(b []byte) (int, error) { return len(b), nil }
func (discardResponseWriter) WriteHeader(int)             {}

// A write longer than the line cap is dropped without being copied.
func TestCaptureStreamStatusOversizedWriteIsNotCopied(t *testing.T) {
	w, _ := captureStreamStatus(discardResponseWriter{header: http.Header{"Content-Type": {"text/event-stream"}}})
	line := []byte("data: " + strings.Repeat("x", reqcommon.MaxSSELineBytes))
	newline := []byte("\n")
	allocs := testing.AllocsPerRun(5, func() {
		_, _ = w.Write(line)
		_, _ = w.Write(newline)
	})
	assert.Zero(t, allocs)
}

// The plain capture, which every path other than the serial decode stages
// uses, does not scan the body and leaves ReadFrom to the wrapped writer.
func TestCaptureResponseStatusDoesNotScanEventStream(t *testing.T) {
	for _, readFrom := range []bool{false, true} {
		t.Run(map[bool]string{false: "write", true: "readfrom"}[readFrom], func(t *testing.T) {
			rec := &readerFromRecorder{ResponseRecorder: httptest.NewRecorder()}
			w, status := captureResponseStatus(rec)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			body := sseRoleChunk + sseErrorEvent + sseDone
			var err error
			if readFrom {
				_, err = w.(io.ReaderFrom).ReadFrom(strings.NewReader(body))
			} else {
				_, err = io.WriteString(w, body)
			}
			require.NoError(t, err)
			assert.Equal(t, body, rec.Body.String())
			assert.False(t, status.streamFailed())
			if readFrom {
				assert.Equal(t, 1, rec.readFromCalls, "ReadFrom must reach the wrapped writer")
			}
		})
	}
}

// An empty event-stream body copied with ReadFrom still reaches the wrapped
// writer's ReadFrom, so a status capture below it sees the implicit 200.
func TestCaptureStreamStatusEmptyEventStreamReadFrom(t *testing.T) {
	rec := &readerFromRecorder{ResponseRecorder: httptest.NewRecorder()}
	outerWriter, outer := captureResponseStatus(rec)
	w, status := captureStreamStatus(outerWriter)
	w.Header().Set("Content-Type", "text/event-stream")
	_, err := w.(io.ReaderFrom).ReadFrom(strings.NewReader(""))
	require.NoError(t, err)
	assert.False(t, status.failed())
	assert.False(t, outer.failed(), "the outer capture must see the implicit 200")
	assert.Equal(t, 1, rec.readFromCalls)
}
