//go:build e2e

package e2e

import (
	"strings"
	"testing"
	"time"
)

// waitForNoCapture waits until the source captured nothing for a moment.
//
// The capture round of the source runs every scan interval: a transaction
// that was captured shows up in the sequence number of the spool. The
// condition has to hold for a moment, the way the catch-up does.
func waitForNoCapture(r *relay, seq uint64) {
	r.t.Helper()
	since := time.Time{}
	if !waitFor(catchUpTimeout, func() bool {
		if r.sourceStats().CapturedSeq != seq {
			since = time.Time{}
			return false
		}
		if since.IsZero() {
			since = time.Now()
			return false
		}
		return time.Since(since) > 100*time.Millisecond
	}) {
		r.t.Fatalf("the source captured %d transactions, want %d", r.sourceStats().CapturedSeq, seq)
	}
}

// TestTheRelayPausesAndResumesThePeers checks that the operator stops the
// relay to the peers and starts it again without touching the peers.
//
// The primary database works on its own while the runtime is paused: the
// write-ahead log of the primary database is given back to SQLite and the
// source captures nothing. The backup comes back on its own after the resume:
// it takes a new baseline and it receives the transactions that follow it.
func TestTheRelayPausesAndResumesThePeers(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(10)

	// The operator pauses the relay to the peers.
	if _, err := r.primary.do("pause-peers"); err != nil {
		t.Fatalf("pause the peers: %v", err)
	}
	src := r.sourceStats()
	if !src.Paused {
		t.Error("the primary side does not report that it is paused")
	}
	if src.Capturing {
		t.Error("the primary side captures while it is paused")
	}
	seq := src.CapturedSeq

	// The backup comes while the runtime is paused: it is refused and it sees
	// why.
	r.startBackup()
	if !waitFor(catchUpTimeout, func() bool {
		err := r.backupStats().LastError
		return err != "" && strings.Contains(err, "paused")
	}) {
		t.Errorf("the backup did not see why it was refused: %q", r.backupStats().LastError)
	}
	if r.backupStats().Connected {
		t.Error("the backup is on the line while the runtime is paused")
	}

	// The primary database works on its own: the business writes and the
	// source captures nothing.
	r.insert(10)
	waitForNoCapture(r, seq)

	// The operator resumes the relay: the backup comes back on its own.
	if _, err := r.primary.do("resume-peers"); err != nil {
		t.Fatalf("resume the peers: %v", err)
	}
	r.waitCatchUp()
	r.compare()

	// The backup holds the rows of the primary database.
	if got := len(r.queryBackup(queryAccounts).Rows); got != 20 {
		t.Errorf("the backup holds %d rows, want 20", got)
	}

	// The operator pauses the relay while the backup is on the line: the
	// backup is not on the line any more.
	if _, err := r.primary.do("pause-peers"); err != nil {
		t.Fatalf("pause the peers: %v", err)
	}
	if !waitFor(catchUpTimeout, func() bool { return !r.backupStats().Connected }) {
		t.Errorf("the backup is still on the line: %+v", r.backupStats())
	}
	seq = r.sourceStats().CapturedSeq
	r.insert(10)
	waitForNoCapture(r, seq)

	// The operator resumes the relay: the backup comes back on its own.
	if _, err := r.primary.do("resume-peers"); err != nil {
		t.Fatalf("resume the peers: %v", err)
	}
	r.waitCatchUp()
	r.compare()
}
