package cli

import (
	"context"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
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

// TestTheSnapshotProgressLoggerLogsTheDownload checks that the log of a
// snapshot download writes a line when the download starts, a line every
// interval and a line when it ends, and that it writes nothing while no
// download is on its way.
func TestTheSnapshotProgressLoggerLogsTheDownload(t *testing.T) {
	log := SnapshotProgressLogger("replica-1")
	out := captureStderr(t, func() {
		log(protocol.SnapshotProgress{})
		log(protocol.SnapshotProgress{Active: true, Received: 100, Total: 1000, Lanes: 8, Rate: 50, ETA: 18 * time.Second})
		log(protocol.SnapshotProgress{Active: true, Received: 500, Total: 1000, Lanes: 8, Rate: 100, ETA: 5 * time.Second})
		log(protocol.SnapshotProgress{Active: false, Received: 1000, Total: 1000, Lanes: 8})
		log(protocol.SnapshotProgress{Active: false, Received: 1000, Total: 1000, Lanes: 8})
	})
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("the log holds %d lines, want 3: %q", len(lines), out)
	}
	for _, want := range []string{
		"replica-1: snapshot download started",
		"received=100 total=1000 rate=50B/s eta=18s lanes=8",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the line of the start does not hold %q: %q", want, lines[0])
		}
	}
	for _, want := range []string{
		"replica-1: snapshot download:",
		"received=500 total=1000 rate=100B/s eta=5s lanes=8",
	} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("the line of the progress does not hold %q: %q", want, lines[1])
		}
	}
	for _, want := range []string{
		"replica-1: snapshot download finished",
		"received=1000 total=1000",
		"lanes=8",
	} {
		if !strings.Contains(lines[2], want) {
			t.Errorf("the line of the end does not hold %q: %q", want, lines[2])
		}
	}
}

// TestTheSnapshotProgressLoggerLogsTheResume checks that a download that
// continues a partial snapshot writes one line with the bytes it resumed.
func TestTheSnapshotProgressLoggerLogsTheResume(t *testing.T) {
	log := SnapshotProgressLogger("backup-1")
	out := captureStderr(t, func() {
		log(protocol.SnapshotProgress{})
		log(protocol.SnapshotProgress{Active: true, Resumed: 4096, Received: 4096, Total: 8192, Lanes: 4, Rate: 1024, ETA: 4 * time.Second})
		log(protocol.SnapshotProgress{Active: false, Received: 8192, Total: 8192, Lanes: 4})
	})
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("the log holds %d lines, want 2: %q", len(lines), out)
	}
	for _, want := range []string{
		"backup-1: snapshot download resumed",
		"resumed=4096 received=4096 total=8192",
		"lanes=4",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the line of the resume does not hold %q: %q", want, lines[0])
		}
	}
	if strings.Contains(lines[0], "snapshot download started") {
		t.Errorf("the line of the resume names a fresh download: %q", lines[0])
	}
	if !strings.Contains(lines[1], "snapshot download finished") {
		t.Errorf("the line of the end does not name the end: %q", lines[1])
	}
	if out := captureStderr(t, func() { log(protocol.SnapshotProgress{}) }); out != "" {
		t.Errorf("the log of an idle download is not empty: %q", out)
	}
}

// TestTheSnapshotProgressLoggerNamesAFailedDownload checks that the line of
// an end tells a failed download from a finished one.
func TestTheSnapshotProgressLoggerNamesAFailedDownload(t *testing.T) {
	log := SnapshotProgressLogger("backup-1")
	out := captureStderr(t, func() {
		log(protocol.SnapshotProgress{Active: true, Received: 10, Total: 100, Lanes: 4})
		log(protocol.SnapshotProgress{Received: 50, Total: 100, Lanes: 4, Failed: true})
	})
	if !strings.Contains(out, "backup-1: snapshot download failed:") {
		t.Errorf("the line of the end does not name the failure: %q", out)
	}
	if strings.Contains(out, "snapshot download finished") {
		t.Errorf("the failed download names a finished download: %q", out)
	}
}

// TestTheFlagsTakeTheSnapshotLanes checks that the flags of the roles bind
// the number of the snapshot lanes and that the check bounds it.
func TestTheFlagsTakeTheSnapshotLanes(t *testing.T) {
	fs := flag.NewFlagSet("slave", flag.ContinueOnError)
	var flags Flags
	flags.Bind(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatalf("parse the flags: %v", err)
	}
	if flags.SnapshotLanes != 8 {
		t.Errorf("the default number of snapshot lanes is %d, want 8", flags.SnapshotLanes)
	}
	if got := flags.Protocol().SnapshotLanes; got != 8 {
		t.Errorf("the protocol takes %d snapshot lanes, want 8", got)
	}

	fs = flag.NewFlagSet("backup", flag.ContinueOnError)
	var custom Flags
	custom.Bind(fs)
	if err := fs.Parse([]string{"-snapshot-lanes", "4"}); err != nil {
		t.Fatalf("parse the flags of the cold backup: %v", err)
	}
	if custom.SnapshotLanes != 4 {
		t.Errorf("the number of snapshot lanes is %d, want 4", custom.SnapshotLanes)
	}
	if got := custom.Protocol().SnapshotLanes; got != 4 {
		t.Errorf("the protocol takes %d snapshot lanes, want 4", got)
	}

	valid := Flags{Root: "root", Token: "token", Database: "db", PeerID: "peer-1", Addr: "127.0.0.1:9000", SnapshotLanes: 4}
	if err := valid.Check(); err != nil {
		t.Errorf("a valid deployment was refused: %v", err)
	}
	for _, lanes := range []int{-1, 0, protocol.MaxSnapshotLanes + 1} {
		invalid := valid
		invalid.SnapshotLanes = lanes
		if err := invalid.Check(); err == nil {
			t.Errorf("a deployment with %d snapshot lanes was accepted", lanes)
		}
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
