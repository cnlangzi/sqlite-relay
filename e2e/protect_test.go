//go:build e2e

package e2e

import (
	"testing"
	"time"
)

// TestTheSourceProtectsThePrimaryDatabaseWhenTheBackupIsGone checks that the
// source stops the relay when the write-ahead log of the primary database is
// at its budget and the capture stands still.
//
// The backup is gone: the spool fills up with the increments that the backup
// does not acknowledge and the frames of the log that the spool does not hold
// stay in the log. The source protects the primary database: the peers are
// refused and the capture is closed. The backup comes back on its own: it
// takes a new baseline and it receives the transactions that follow it.
func TestTheSourceProtectsThePrimaryDatabaseWhenTheBackupIsGone(t *testing.T) {
	r := newRelay(t)
	r.writeSettings(settings{SpoolMaxBytes: 1 << 20, WALMaxBytes: 256 << 10})
	r.startPrimary()
	r.createSchema()
	r.startBackup()
	r.waitCatchUp()

	// The backup is away: the spool fills up with the increments that the
	// backup does not acknowledge.
	if err := r.backup.crash(); err == nil {
		t.Fatal("the backup was killed, want the error of the wait")
	}
	r.fillTheSpool()

	// The business keeps writing: the frames of the log that the spool does
	// not hold grow past the budget of the driver.
	//
	// The peak of the log and the time the protection took are recorded: the
	// protection follows within a few scan intervals.
	var peak int64
	started := time.Now()
	for range 20 {
		r.insert(10)
		if live := r.sourceStats().Driver.WALLiveBytes; live > peak {
			peak = live
		}
	}
	if !waitFor(catchUpTimeout, func() bool { return r.sourceStats().Protected }) {
		t.Fatalf("the source does not protect the primary database: %+v", r.sourceStats())
	}
	delay := time.Since(started)
	src := r.sourceStats()
	if peak <= src.Driver.WALMaxBytes {
		t.Errorf("the log of the primary database peaked at %d bytes, want more than the %d bytes of the budget",
			peak, src.Driver.WALMaxBytes)
	}
	t.Logf("the log peaked at %d bytes, the protection took %v", peak, delay)
	if src.Capturing {
		t.Error("the source captures while it protects the primary database")
	}
	if !src.SnapshotRequired {
		t.Error("the source does not report that the peers need a new baseline")
	}
	if src.ProtectionReason == "" {
		t.Error("the source does not say why it protects the primary database")
	}

	// The backup comes back on its own: the source lets it probe the stream
	// and the protection is lifted.
	//
	// The business keeps writing: the frames of the log are written back and
	// the next write starts a new generation of the log.
	r.startBackup()
	deadline := time.Now().Add(catchUpTimeout)
	for time.Now().Before(deadline) {
		r.insert(1)
		if !r.sourceStats().Protected {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if r.sourceStats().Protected {
		t.Fatalf("the source does not lift the protection: %+v", r.sourceStats())
	}
	r.waitCatchUp()
	r.compare()
}
