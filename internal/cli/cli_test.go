package cli

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestTheReportLogsTheRecovery checks that the report tells that the relay
// works again when the failure is over.
func TestTheReportLogsTheRecovery(t *testing.T) {
	var out string
	run := func() {
		// The report ends after the second round: the recovery is logged
		// then.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		round := 0
		Report(ctx, filepath.Join(t.TempDir(), statusName), "the relay",
			func() int { return round },
			func(int) string {
				round++
				if round == 1 {
					return "the spool is full"
				}
				cancel()
				return ""
			})
	}
	out = captureStderr(t, run)
	failed := strings.Index(out, "the relay failed: the spool is full")
	recovered := strings.Index(out, "the relay recovered")
	if failed < 0 {
		t.Fatalf("the log does not hold the failure: %q", out)
	}
	if recovered < 0 {
		t.Fatalf("the log does not hold the recovery: %q", out)
	}
	if recovered < failed {
		t.Errorf("the log holds the recovery before the failure: %q", out)
	}
}

// captureStderr returns the lines that the program wrote to the standard
// error while it ran.
func captureStderr(t *testing.T, run func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	old := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = old }()

	run()

	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(out)
}
