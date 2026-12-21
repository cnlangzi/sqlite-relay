package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
)

// TestACountOfAnotherGenerationDoesNotEnterTheBoundary checks that the
// writers of the boundary record a count only when it belongs to the
// generation of the capture cursor.
//
// The frames of a generation start over when SQLite resets the log: a count
// of another generation says nothing about the frames of the generation that
// is reset. A driver that counts it reports a loss that never happened and
// the consumer rebuilds its stream over and over.
func TestACountOfAnotherGenerationDoesNotEnterTheBoundary(t *testing.T) {
	d, db, path := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)
	cursor := d.cursorPosition()

	// The log on the disk names another generation: every count that the
	// writers read belongs to that generation.
	other := filepath.Join(t.TempDir(), "other.db")
	otherDriver, err := Open(context.Background(),
		WithDSN(other+"?_journal_mode=WAL"),
		WithScanInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer otherDriver.Close()
	otherDB := sql.OpenDB(otherDriver.Connector())
	defer otherDB.Close()
	if _, err := otherDB.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	header, err := os.ReadFile(other + "-wal")
	if err != nil {
		t.Fatalf("read the header of the other log: %v", err)
	}
	if err := os.WriteFile(path+"-wal", header[:wal.HeaderSize], 0o644); err != nil {
		t.Fatalf("write the header of the log: %v", err)
	}
	otherHeader, err := wal.ReadHeader(path + "-wal")
	if err != nil {
		t.Fatalf("read the header of the log: %v", err)
	}

	// Every writer of the boundary records a count of the other
	// generation: the capture round, the periodic scan, the forced reclaim
	// and the anchor.
	d.noteWALBoundary(1000, otherHeader.Salt1, otherHeader.Salt2)
	d.noteBoundary(context.Background())
	d.noteReclaimBoundary(1000)
	d.setWALBoundary(1000, otherHeader.Salt1, otherHeader.Salt2)

	d.mu.Lock()
	boundary := d.walBoundary
	d.mu.Unlock()
	if boundary.salt1 != cursor.Salt1 || boundary.salt2 != cursor.Salt2 {
		t.Errorf("the boundary of the log names the generation %d/%d, want the generation %d/%d of the cursor",
			boundary.salt1, boundary.salt2, cursor.Salt1, cursor.Salt2)
	}
	if boundary.frames > cursor.Frame {
		t.Errorf("the boundary of the log is %d, want at most the %d frames the cursor captured", boundary.frames, cursor.Frame)
	}

	// The change of the generation does not report a loss.
	hdr := wal.Header{Salt1: 1, Salt2: 2}
	if err := d.handleGenerationChange(hdr); err != nil {
		t.Fatalf("the driver reported the frames of another generation as a loss: %v", err)
	}
}

// TestASkippedGenerationIsALoss checks that the driver reports a generation
// of the log that the capture never saw.
//
// SQLite raises the checkpoint sequence number of the header by one at every
// reset of the log. A header that is more than one ahead of the generation of
// the cursor skipped a generation: every frame of it is lost.
func TestASkippedGenerationIsALoss(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)

	// The driver captured every frame of the generation the cursor is in.
	cursor := d.cursorPosition()
	setBoundary(d, cursor.Frame)

	d.mu.Lock()
	seq := d.cursorSeq
	d.mu.Unlock()

	// The log is two generations ahead: a generation was skipped.
	hdr := wal.Header{Salt1: cursor.Salt1 + 2, Salt2: cursor.Salt2, CheckpointSeq: seq + 2}
	err := d.handleGenerationChange(hdr)
	if !errors.Is(err, ErrSnapshotRequired) {
		t.Fatalf("the driver did not report the skipped generation: %v", err)
	}
	if !namesGeneration(err, cursor.Salt1, cursor.Salt2) {
		t.Errorf("the error does not name the generation %d/%d of the cursor: %v", cursor.Salt1, cursor.Salt2, err)
	}
	if !namesGeneration(err, hdr.Salt1, hdr.Salt2) {
		t.Errorf("the error does not name the generation %d/%d of the log: %v", hdr.Salt1, hdr.Salt2, err)
	}
}

// TestTheNextGenerationIsNotALoss checks that a reset of the log that follows
// the generation of the cursor does not report a loss.
//
// The driver captured every frame of the generation the cursor is in: the
// frames of the next one are the business of the consumer.
func TestTheNextGenerationIsNotALoss(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)

	cursor := d.cursorPosition()
	setBoundary(d, cursor.Frame)

	d.mu.Lock()
	seq := d.cursorSeq
	d.mu.Unlock()

	hdr := wal.Header{Salt1: cursor.Salt1 + 1, Salt2: cursor.Salt2, CheckpointSeq: seq + 1}
	if err := d.handleGenerationChange(hdr); err != nil {
		t.Errorf("the driver reported the reset of the log as a loss: %v", err)
	}
}

// namesGeneration reports whether the error names the generation.
func namesGeneration(err error, salt1, salt2 uint32) bool {
	return contains(err.Error(), fmt.Sprintf("generation %d/%d", salt1, salt2))
}
