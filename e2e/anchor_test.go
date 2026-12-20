//go:build e2e

package e2e

import (
	"testing"
)

// TestTheRelaySurvivesAResetOfTheLogWhileTheBackupTakesItsSnapshot checks
// that the relay survives a reset of the write-ahead log of the primary while
// the backup takes its first snapshot.
//
// The frames that were committed after the boundary of the anchor stay in the
// log until the capture took them: the chain of the backup is not broken, the
// epoch of the spool does not move and the backup does not need a second
// baseline.
//
// The reset of the log comes from the reclaim of the driver: the log of the
// primary grows over its limit while the backup takes its snapshot and the
// driver writes the frames of the log back into the database file.
func TestTheRelaySurvivesAResetOfTheLogWhileTheBackupTakesItsSnapshot(t *testing.T) {
	r := newRelay(t)
	// The log of the primary is reset when it grows over its limit.
	r.writeSettings(settings{WALMaxBytes: 1 << 20, TruncateOnReclaim: true})
	r.startPrimary()
	r.createSchema()
	r.insert(100)

	epoch := r.sourceStats().Spool.Epoch

	// The primary writes while the backup takes its first snapshot: the log
	// of the primary grows over its limit and the driver resets it.
	written := make(chan error, 1)
	go func() {
		_, err := r.primary.do("insert-rate 4000 500")
		written <- err
	}()

	r.startBackup()
	if err := <-written; err != nil {
		t.Fatalf("the primary did not write: %v", err)
	}
	r.waitCatchUp()

	// The source did not ask for a resync and the epoch of the spool did not
	// move.
	st := r.sourceStats()
	if st.Resyncs != 0 {
		t.Errorf("the source asked for %d resyncs, want none", st.Resyncs)
	}
	if st.Spool.Epoch != epoch {
		t.Errorf("the epoch of the spool is %d, want %d", st.Spool.Epoch, epoch)
	}
	// The backup installed one snapshot: it did not need a second baseline.
	if bs := r.backupStats(); bs.Snapshots != 1 {
		t.Errorf("the backup installed %d snapshots, want one", bs.Snapshots)
	}

	r.compare()
}
