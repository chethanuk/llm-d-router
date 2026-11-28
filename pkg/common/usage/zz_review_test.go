package usage

import "testing"

func TestReviewUsageOnlyFrameRows(t *testing.T) {
	spaceless := "data:{\"choices\":[],\"usage\":{\"prompt_tokens\":5}}\n"
	rows := []struct {
		name string
		line string
		want bool
	}{
		{"spaceless", spaceless, true},
		{"spaceless crlf", "data:{\"choices\":[],\"usage\":{\"prompt_tokens\":5}}\r\n", true},
		{"spaceless unterminated", "data:{\"choices\":[],\"usage\":{\"prompt_tokens\":5}}", true},
		{"spaced", "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5}}\n", true},
		{"done", "data: [DONE]\n", false},
		{"done spaceless", "data:[DONE]\n", false},
		{"blank", "\n", false},
		{"event", "event: usage\n", false},
		{"data prefix word", "database: {\"choices\":[],\"usage\":{}}\n", false},
		{"empty data", "data:\n", false},
		{"spaceless choices", "data:{\"choices\":[{}],\"usage\":{\"prompt_tokens\":5}}\n", false},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			if got := UsageOnlyFrame([]byte(tc.line)); got != tc.want {
				t.Fatalf("UsageOnlyFrame(%q) = %v, want %v", tc.line, got, tc.want)
			}
		})
	}
}
