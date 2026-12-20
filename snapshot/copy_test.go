package snapshot

import (
	"context"
	"os"
	"testing"
)

// TestTheCopyThatFailsLeavesNoFileBehind checks that the copy lane removes
// the file of a copy that did not come out.
//
// The file of a copy is the size of the primary database: a copy that fails
// over and over fills the disk of the source.
func TestTheCopyThatFailsLeavesNoFileBehind(t *testing.T) {
	d, path := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	createTable(t, d)
	insert(t, d, "first")

	// The database is gone: the copy of it does not come out.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove the database: %v", err)
	}
	if _, _, err := p.Copy(context.Background()); err == nil {
		t.Fatal("the producer copied a database that is gone")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory of the snapshots: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("the directory of the snapshots holds %d files, want none", len(entries))
	}
}
