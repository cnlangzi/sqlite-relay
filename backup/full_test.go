package backup

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestTheFullBackupTakesACopyOnEveryConnection checks that a backup in the
// full mode installs a copy of the primary database on every connection.
func TestTheFullBackupTakesACopyOnEveryConnection(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	cfg.Protocol.Mode = protocol.ModeFull
	cfg.Protocol.RefreshInterval = 200 * time.Millisecond
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	backup := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if !waitFor(t, func() bool { return len(rowsOf(backup)) == 1 }) {
		t.Fatalf("the backup holds %v, want the rows of the snapshot", rowsOf(backup))
	}
	if !p.app.NeedsSnapshot() {
		t.Error("the backup does not ask for a copy of the database")
	}
	if got := p.Stats().Mode; got != "full" {
		t.Errorf("the mode of the backup is %q, want full", got)
	}

	// The primary database changes: the next copy holds the new row.
	write(t, primary, "second")
	provider.setData(t, primary)
	if !waitFor(t, func() bool { return len(rowsOf(backup)) == 2 }) {
		t.Fatalf("the backup holds %v, want the rows of the primary", rowsOf(backup))
	}
}

// TestTheFullBackupRefusesTheIncrements checks that a backup in the full
// mode does not apply the increments of the stream.
func TestTheFullBackupRefusesTheIncrements(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", false)
	app := newTestApplier(t, dir, "app.db")
	app.full = true
	installSnapshot(t, app, primary, "app.db", 1, 0)

	before := mustRead(t, filepath.Join(dir, dbName))
	tx := transaction(t, primary, 1)
	if err := app.Apply(context.Background(), tx); err == nil {
		t.Fatal("the applier applied a transaction of the stream")
	}
	after := mustRead(t, filepath.Join(dir, dbName))
	if string(before) != string(after) {
		t.Error("the backup database changed, want the copy of the snapshot")
	}
}

// TestTheBackupClosesTheOldHandleOfTheDatabase checks that the applier holds
// one handle of the backup database.
//
// The handle of the file that a snapshot replaces is closed: it may not stay
// open under the feet of the business.
func TestTheBackupClosesTheOldHandleOfTheDatabase(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", false)
	app := newTestApplier(t, dir, "app.db")

	installSnapshot(t, app, primary, "app.db", 1, 0)
	first := app.file
	if first == nil {
		t.Fatal("the applier holds no handle of the backup database")
	}
	installSnapshot(t, app, primary, "app.db", 1, 0)

	if _, err := first.Write([]byte("the old handle")); !errors.Is(err, os.ErrClosed) {
		t.Errorf("the old handle returned %v, want %v", err, os.ErrClosed)
	}
	if app.file == nil {
		t.Fatal("the applier holds no handle of the backup database")
	}
	if app.file == first {
		t.Error("the applier still holds the handle of the file that was replaced")
	}
}

// rowsOf returns the rows of the table of a database.
//
// It returns nothing when the database cannot be read: the file of the
// backup is replaced while the test reads it.
func rowsOf(path string) []string {
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		return nil
	}
	defer db.Close()
	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil
	}
	return out
}

// setData makes the provider produce the bytes of a database file.
func (p *fakeProvider) setData(t *testing.T, path string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.data = mustRead(t, path)
}
