package logging

import (
	"testing"

	"github.com/spf13/pflag"
	uberzap "go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// same order as cmd/epp/runner: Parse, Complete, Validate
func TestHuntNegativeVerbosity(t *testing.T) {
	for _, arg := range []string{"-v=2", "-v=-1", "-v=-5"} {
		t.Run(arg, func(t *testing.T) {
			opts := NewOptions()
			fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
			opts.AddFlags(fs)
			if err := fs.Parse([]string{arg}); err != nil {
				t.Fatal(err)
			}
			if err := opts.Complete(); err != nil {
				t.Fatal(err)
			}
			if err := opts.Validate(); err != nil {
				t.Fatal(err)
			}
			lvl := opts.ZapOptions.Level.(uberzap.AtomicLevel)
			t.Logf("LogVerbosity=%d zap level=%d", opts.LogVerbosity, lvl.Level())
			for _, l := range []zapcore.Level{zapcore.InfoLevel, zapcore.ErrorLevel} {
				if !lvl.Enabled(l) {
					t.Errorf("%s logs are disabled", l)
				}
			}
		})
	}
}
