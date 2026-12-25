package file

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestHuntReloadKeepsLiveEndpoint(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"typo in port", "endpoints:\n- name: ep1\n  namespace: ns1\n  address: 10.0.0.1\n  port: \"80000\"\n- name: ep2\n  address: 10.0.0.2\n  port: \"8001\"\n"},
		{"empty file", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTemp(t, validYAML)
			n := &recordingNotifier{}
			fd := newFD(path, true)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- fd.Start(ctx, n) }()
			<-fd.Ready()
			time.Sleep(200 * time.Millisecond)
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			cancel()
			<-done
			if len(n.deleted) != 0 {
				t.Errorf("live endpoints deleted: %v", n.deleted)
			}
		})
	}
}
