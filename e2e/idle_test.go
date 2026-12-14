//go:build e2e

package e2e

import (
	"strings"
	"testing"
)

// TestThePrimaryWaitsForTheBackup checks that the primary side waits for a
// backup.
//
// The primary side captures nothing and the write-ahead log of the primary
// database does not hold the frames of the business.
func TestThePrimaryWaitsForTheBackup(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(1000)

	// The primary side waits for a backup.
	st := r.sourceStats()
	if !st.Idle {
		t.Error("the primary side does not wait for a backup")
	}
	if st.CapturedSeq != 0 {
		t.Errorf("the primary side captured %d transactions, want none", st.CapturedSeq)
	}
	// The driver writes the frames of the log back: the log of the primary
	// database does not grow.
	if !waitFor(catchUpTimeout, func() bool {
		return r.sourceStats().Driver.Checkpoint.Checkpointed > 0
	}) {
		t.Errorf("the driver did not write the frames of the log back: %+v", r.sourceStats().Driver.Checkpoint)
	}

	// The backup comes: it takes a baseline and the increments follow.
	r.startBackup()
	r.waitCatchUp()
	r.compare()
}

// TestTheDriverReportsTheLogThatItCannotReclaim checks that the primary
// side reports a write-ahead log that it cannot take back.
//
// The backup is away and the spool is full: the capture stands still and the
// frames of the log pile up. The driver reclaims the log without waiting for
// the acknowledgement of the backup and it reports the log it cannot take
// back.
func TestTheDriverReportsTheLogThatItCannotReclaim(t *testing.T) {
	r := newRelay(t)
	r.writeSettings(settings{SpoolMaxBytes: 1 << 20, WALLimitBytes: 256 << 10})
	r.startPrimary()
	r.createSchema()
	r.startBackup()
	r.waitCatchUp()

	// The backup is away: the spool fills up with the increments that the
	// backup does not acknowledge and the capture stands still.
	if err := r.backup.crash(); err == nil {
		t.Fatal("the backup was killed, want the error of the wait")
	}
	r.insert(2000)

	// The log of the primary grew over its limit: the driver reports it.
	if !waitFor(catchUpTimeout, func() bool {
		return strings.Contains(r.sourceStats().Driver.LastError, "the write-ahead log holds")
	}) {
		t.Errorf("the driver did not report the log: %+v", r.sourceStats().Driver)
	}
}
