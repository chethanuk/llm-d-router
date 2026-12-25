package tracing

import "testing"

func TestHuntNaNSamplerArg(t *testing.T) {
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "NaN")
	f, err := samplerFraction()
	if err == nil || f != defaultSamplerArg {
		t.Fatalf("fraction=%v err=%v, want %v and an error", f, err, defaultSamplerArg)
	}
}
