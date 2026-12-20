package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestTheAnchorKeepsTheFramesThatFollowItsBoundary checks that the frames
// that were committed after the boundary of an anchor stay in the log until
// the capture took them.
//
// The anchor opens the capture: the checkpoint manager writes the frames of
// the log back only when the consumer acknowledged them. A capture that stays
// closed while the anchor is produced lets the checkpoint manager write the
// frames back, and the reset of the log that follows loses the frames that
// were committed after the boundary.
func TestTheAnchorKeepsTheFramesThatFollowItsBoundary(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)

	// The chain has no anchor: the capture is closed.
	d.StopCapture()

	dir := t.TempDir()
	if _, err := d.Anchor(context.Background(), filepath.Join(dir, "anchor.db")); err != nil {
		t.Fatalf("Anchor: %v", err)
	}

	// The business keeps writing while the periodic work of the driver
	// runs: the checkpoint manager wants to write the frames back.
	const commits = 20
	for i := range commits {
		insert(t, db, fmt.Sprintf("v%d", i))
		time.Sleep(10 * time.Millisecond)
	}

	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) != commits {
		t.Errorf("the batch holds %d changes, want the %d transactions that followed the boundary", len(batch.Changes), commits)
	}
}

// TestTheAnchorLeavesTheCaptureOpen checks that the anchor opens the capture
// of a driver that does not capture.
//
// The chain has no anchor: the capture is closed and the driver writes the
// frames of the log back on its own. The anchor is the baseline of the chain
// and the capture continues after its boundary.
func TestTheAnchorLeavesTheCaptureOpen(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)

	d.StopCapture()
	if d.Capturing() {
		t.Fatal("the driver captures after it was closed")
	}

	dir := t.TempDir()
	if _, err := d.Anchor(context.Background(), filepath.Join(dir, "anchor.db")); err != nil {
		t.Fatalf("Anchor: %v", err)
	}
	if !d.Capturing() {
		t.Error("the anchor did not open the capture")
	}
}

// TestTheCopyDoesNotMoveTheCaptureCursor checks that a copy of the database
// leaves the capture cursor of the driver where it is.
//
// A peer that only wants a copy of the database does not consume the chain:
// the cursor may not move and the increments of the chain may not skip a
// transaction.
func TestTheCopyDoesNotMoveTheCaptureCursor(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)
	before := d.cursorPosition()

	dir := t.TempDir()
	if _, err := d.Copy(context.Background(), filepath.Join(dir, "copy.db")); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if got := d.cursorPosition(); got != before {
		t.Errorf("the cursor is at %s, want %s", got, before)
	}
}

// TestTheAnchorThatFailsGivesTheCursorBack checks that an anchor that did
// not come out gives the capture cursor back.
//
// The anchor moves the cursor to its boundary before the copy is checked: an
// anchor that fails and keeps the cursor would lose the increments between
// the old cursor and the boundary of the anchor.
func TestTheAnchorThatFailsGivesTheCursorBack(t *testing.T) {
	d, db, path := newTestDriver(t)
	createTable(t, db)
	for range 40 {
		insert(t, db, strings.Repeat("x", 2000))
	}
	scanAll(t, d)

	// The frames of the log are written back into the database file and the
	// log is emptied: the file holds every page of the database.
	if err := d.Abandon(context.Background()); err != nil {
		t.Fatalf("Abandon: %v", err)
	}
	// A page of the database file is garbage: the copy of the file is not a
	// valid database.
	corruptPage(t, path, int64(d.pageSize)*2, d.pageSize)

	// The business writes: the log of the primary holds a frame again. The
	// driver does not capture it: the cursor is behind the boundary of the
	// anchor.
	insert(t, db, "after")
	before := d.cursorPosition()

	dir := t.TempDir()
	if _, err := d.Anchor(context.Background(), filepath.Join(dir, "anchor.db")); err == nil {
		t.Fatal("the anchor of a corrupt database came out")
	}
	if got := d.cursorPosition(); got != before {
		t.Errorf("the cursor is at %s, want %s", got, before)
	}
	if !d.Capturing() {
		t.Error("the anchor closed the capture of a driver that was capturing")
	}
}

// corruptPage writes garbage into a page of a database file.
func corruptPage(t *testing.T, path string, offset int64, size int) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(make([]byte, size), offset); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
