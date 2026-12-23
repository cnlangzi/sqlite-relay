package driver

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// heldCopy holds the copy of the database file of a snapshot.
//
// The copy waits for the resume, the test writes to the database while it
// waits.
type heldCopy struct {
	held    chan struct{}
	release chan struct{}
	once    sync.Once
}

// holdCopy makes the next snapshot hold the copy of the database file.
func holdCopy(d *Driver) *heldCopy {
	h := &heldCopy{held: make(chan struct{}), release: make(chan struct{})}
	d.copyHook = func() {
		// A snapshot that is tried again holds the copy a second time:
		// the channel is closed once.
		h.once.Do(func() { close(h.held) })
		<-h.release
	}
	return h
}

// wait waits until the copy holds.
func (h *heldCopy) wait(t *testing.T) {
	t.Helper()
	select {
	case <-h.held:
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot did not hold the copy of the database file")
	}
}

// resume lets the copy run.
func (h *heldCopy) resume() {
	close(h.release)
}

// acknowledge takes the increments of the log and acknowledges them.
//
// The checkpoint manager writes the frames of the log back only when the
// consumer acknowledged them.
func acknowledge(t *testing.T, d *Driver) {
	t.Helper()
	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		return
	}
	if err := d.CaptureAck(context.Background(), batch.To); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
}

// TestTheCheckpointContinuesWhileTheSnapshotCopiesTheDatabase checks that
// the checkpoint manager writes the log back while a snapshot copies the
// database file.
//
// The snapshot holds a read mark of its boundary: the checkpoint writes the
// frames of the log back up to the mark, the frames that are older than the
// boundary go back into the database file while the copy waits.
func TestTheCheckpointContinuesWhileTheSnapshotCopiesTheDatabase(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for range 20 {
		insert(t, db, "a")
	}
	acknowledge(t, d)

	// The business writes again: the frames of the log are held back until
	// the consumer acknowledged them.
	for range 10 {
		insert(t, db, "b")
	}

	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Copy(context.Background(), path)
		done <- err
	}()
	hold.wait(t)

	before := d.Stats().BackfillFrames
	// The business keeps writing and the consumer keeps acknowledging: the
	// checkpoint manager writes the log back while the copy waits.
	for range 10 {
		insert(t, db, "c")
		acknowledge(t, d)
		time.Sleep(20 * time.Millisecond)
	}
	after := d.Stats().BackfillFrames
	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if after <= before {
		t.Errorf("the log was written back to frame %d while the copy waited, want more than %d", after, before)
	}
}

// TestTheSnapshotIsTheStateOfItsBoundary checks that a snapshot holds the
// rows that were committed up to its boundary.
//
// The database is written while the copy waits: the rows are deleted and
// written again, the database shrinks and grows. The snapshot is the state
// of the database at its boundary and nothing else.
func TestTheSnapshotIsTheStateOfItsBoundary(t *testing.T) {
	d, db, _ := newShrinkingDriver(t)
	for i := range 200 {
		insert(t, db, strings.Repeat("x", 200)+fmt.Sprint(i))
	}
	acknowledge(t, d)
	// The frames of the log are held back: the log is not written back
	// entirely and the snapshot has to read the frames of the log.
	for i := range 10 {
		insert(t, db, fmt.Sprintf("row-%d", i))
	}

	hold := holdCopy(d)
	snapPath := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Copy(context.Background(), snapPath)
		done <- err
	}()
	hold.wait(t)

	// The rows of the boundary: the frames that were committed after it
	// belong to the increments that follow the snapshot.
	want := queryRows(t, db)

	// The business deletes the rows and writes new ones: the database
	// shrinks and grows while the copy waits.
	if _, err := db.Exec("DELETE FROM t WHERE id <= 190"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	acknowledge(t, d)
	for i := range 5 {
		insert(t, db, fmt.Sprintf("later-%d", i))
		acknowledge(t, d)
	}

	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if err := checkIntegrity(snapPath); err != nil {
		t.Fatalf("the snapshot is not a valid database: %v", err)
	}
	got := readRows(t, snapPath)
	if len(got) != len(want) {
		t.Fatalf("the snapshot holds %d rows, want the %d rows of the boundary", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d is %q in the snapshot and %q in the primary", i, got[i], want[i])
		}
	}
}

// TestTheSnapshotHoldsNoFrameThatIsNewerThanItsBoundary checks that the
// frames that were committed after the boundary of a snapshot do not reach
// the database file while it is copied.
func TestTheSnapshotHoldsNoFrameThatIsNewerThanItsBoundary(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for range 20 {
		insert(t, db, "a")
	}
	acknowledge(t, d)
	for range 10 {
		insert(t, db, "b")
	}

	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan struct {
		snap *Snapshot
		err  error
	})
	go func() {
		snap, err := d.Copy(context.Background(), path)
		done <- struct {
			snap *Snapshot
			err  error
		}{snap, err}
	}()
	hold.wait(t)

	// The frames that were committed after the boundary may not be written
	// back into the database file: they are newer than the snapshot.
	for range 10 {
		insert(t, db, "c")
		acknowledge(t, d)
		time.Sleep(20 * time.Millisecond)
	}
	backfill := d.Stats().BackfillFrames
	hold.resume()
	res := <-done
	if res.err != nil {
		t.Fatalf("Copy: %v", res.err)
	}
	if uint64(backfill) > res.snap.Pos.Frame {
		t.Errorf("the log was written back to frame %d, want at most the boundary %d", backfill, res.snap.Pos.Frame)
	}
}

// TestTheSnapshotOfALogThatWasWrittenBackEntirely checks the snapshot of a
// database whose log was written back entirely.
//
// The reader ignores the log in that case: the database file holds every
// change that was committed and it stands still while the snapshot copies it.
// The log may be reset while the copy waits: the snapshot is the database
// file and the capture continues in the new generation of the log.
func TestTheSnapshotOfALogThatWasWrittenBackEntirely(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for range 10 {
		insert(t, db, "a")
	}
	acknowledge(t, d)

	// The log was written back entirely: the next write starts a new
	// generation of it.
	waitForBackfill(t, d, 10)

	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Copy(context.Background(), path)
		done <- err
	}()
	hold.wait(t)

	// The business writes: the log starts a new generation while the copy
	// waits.
	insert(t, db, "b")
	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if err := checkIntegrity(path); err != nil {
		t.Fatalf("the snapshot is not a valid database: %v", err)
	}
	rows := readRows(t, path)
	if len(rows) != 10 {
		t.Fatalf("the snapshot holds %d rows (%v), want the 10 rows of the database", len(rows), rows)
	}

	// The capture continues in the new generation of the log: the frames
	// that were committed after the boundary are handed out and no snapshot
	// is required.
	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Fatal("the increments after the snapshot were lost")
	}
}

// TestTheSnapshotIsTakenAgainWhenTheLogIsResetWhileTheMarkIsTaken checks
// that a snapshot is taken again when the log is reset while the read mark
// is taken.
//
// The reader of a log that was written back entirely ignores the log: the
// reset of the log does not wait for it. The mark of the snapshot belongs
// to the generation of the log that was there when it was taken: a mark
// that spans two generations is void and the snapshot is taken again.
func TestTheSnapshotIsTakenAgainWhenTheLogIsResetWhileTheMarkIsTaken(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for range 10 {
		insert(t, db, "a")
	}
	acknowledge(t, d)
	// The log was written back entirely: the reader of the log ignores it
	// and the next write starts a new generation of it.
	waitForFullBackfill(t, d)

	// The business writes while the read mark is taken: the log is reset and
	// the transaction is committed in the new generation of it. The hook runs
	// on every attempt of the snapshot: the driver takes the snapshot again.
	var calls int
	var once sync.Once
	d.markHook = func() {
		calls++
		once.Do(func() { insert(t, db, "b") })
	}

	path := filepath.Join(t.TempDir(), "snapshot.db")
	if _, err := d.Snapshot(context.Background(), path); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if calls < 2 {
		t.Errorf("the snapshot took the read mark %d times, want the attempt that the reset voided and the one that came out", calls)
	}
	// The transaction of the new generation is in the baseline: it is not
	// lost and it is not handed out again.
	rows := readRows(t, path)
	if len(rows) != 11 {
		t.Fatalf("the snapshot holds %d rows (%v), want the 11 rows of the database", len(rows), rows)
	}
	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) != 0 {
		t.Errorf("the capture handed out %d increments that the baseline holds", len(batch.Changes))
	}
}

// TestTheSnapshotKeepsItsReadMarkWhenTheCallerGivesUp checks that a
// snapshot that is given up stays the state of the database at its boundary.
//
// The read mark of the snapshot belongs to the driver: a caller that cancels
// the context of its snapshot may not take the mark back. The checkpoint
// would write the frames of the log back into the database file while the
// copy runs and the copy would hold a change that was committed after the
// boundary.
func TestTheSnapshotKeepsItsReadMarkWhenTheCallerGivesUp(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	// The driver does not capture: the checkpoint manager writes the log
	// back on its own.
	d.StopCapture()
	waitForBackfill(t, d, 1)

	ctx, cancel := context.WithCancel(context.Background())
	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Copy(ctx, path)
		done <- err
	}()
	hold.wait(t)

	// The caller gives up while the copy waits.
	cancel()
	// The business writes and the checkpoint manager writes the log back:
	// the frames that were committed after the boundary may not reach the
	// database file.
	insert(t, db, "b")
	if _, err := d.Checkpoint(context.Background()); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	backfill := d.Stats().BackfillFrames

	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if backfill > 1 {
		t.Errorf("the log was written back to frame %d, want the frame of the boundary", backfill)
	}
	rows := readRows(t, path)
	if len(rows) != 1 {
		t.Errorf("the snapshot holds %d rows (%v), want the row of the boundary", len(rows), rows)
	}
}

// TestTheSnapshotDoesNotHoldTheLogInMemory checks that the memory a
// snapshot takes does not depend on the size of the log.
//
// The log holds 64 MiB of frames: the snapshot reads them to find the pages
// that are not in the database file yet, it does not keep them.
func TestTheSnapshotDoesNotHoldTheLogInMemory(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(time.Hour))
	createTable(t, db)
	blob := strings.Repeat("x", 1<<20)
	for range 64 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", blob); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	info, err := os.Stat(d.walPath)
	if err != nil {
		t.Fatalf("stat WAL: %v", err)
	}
	if info.Size() < 64<<20 {
		t.Fatalf("the log holds %d bytes, want at least 64 MiB", info.Size())
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	if _, err := d.Copy(context.Background(), path); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	runtime.ReadMemStats(&after)
	if used := after.TotalAlloc - before.TotalAlloc; used >= 8<<20 {
		t.Errorf("the snapshot allocated %d bytes, want less than 8 MiB", used)
	}
}

// TestTheLimitOfTheLogHoldsWhileTheSnapshotCopiesTheDatabase checks that
// the driver tries to give the space of the log back while a snapshot copies
// the database file.
//
// A snapshot holds the log: the reclaim does not take the write lock and the
// reason of the reclaim says why the space was not given back.
func TestTheLimitOfTheLogHoldsWhileTheSnapshotCopiesTheDatabase(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond), WithWALMaxBytes(1<<20))
	createTable(t, db)
	for range 20 {
		insert(t, db, "a")
	}
	acknowledge(t, d)

	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Copy(context.Background(), path)
		done <- err
	}()
	hold.wait(t)

	blob := strings.Repeat("y", 1<<16)
	for range 64 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", blob); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	acknowledge(t, d)
	waitForReclaim(t, d)

	// The state is read while the copy holds the log: the reclaim that
	// follows the copy may take the write lock, the snapshot does not hold
	// the log any more then.
	stats := d.Stats()
	if stats.Reclaim.At.IsZero() {
		t.Fatal("the driver did not try to give the space of the log back")
	}
	if !strings.Contains(stats.Reclaim.Reason, "a snapshot holds the write-ahead log") {
		t.Errorf("the reclaim does not name the snapshot that holds the log: %q", stats.Reclaim.Reason)
	}
	if stats.ReclaimWriteLocks != 0 {
		t.Errorf("the reclaim took the write lock %d times while the snapshot held the log", stats.ReclaimWriteLocks)
	}

	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Copy: %v", err)
	}
}

// TestTheReclaimDoesNotRunWhileASnapshotHoldsTheLog checks that the reclaim
// does not take the write lock while a snapshot holds a read mark of the log.
//
// A snapshot holds the log while it copies the database file: a checkpoint
// cannot write the frames behind the mark back into the database file. The
// reclaim would stop the business writers for nothing.
//
// The reclaim runs again when the snapshot gives the log back.
func TestTheReclaimDoesNotRunWhileASnapshotHoldsTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1),
		// The reclaim does not wait for the interval after a snapshot: the
		// skipped attempt took no write lock.
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)

	hold := holdCopy(d)
	path := filepath.Join(t.TempDir(), "snapshot.db")
	done := make(chan error, 1)
	go func() {
		_, err := d.Snapshot(context.Background(), path)
		done <- err
	}()
	hold.wait(t)

	// The business writes while the copy waits: the frames are committed
	// after the mark of the snapshot and the checkpoint cannot write them
	// back.
	insert(t, db, "b")

	// The snapshot holds the log: the reclaim gives up without taking the
	// write lock.
	for range 3 {
		d.maybeReclaim(context.Background())
	}
	stats := d.Stats()
	if stats.Reclaim.Done {
		t.Fatalf("the reclaim wrote the log back while the snapshot held it: %+v", stats.Reclaim)
	}
	if !strings.Contains(stats.Reclaim.Reason, "a snapshot holds the write-ahead log") {
		t.Fatalf("the reclaim does not name the snapshot that holds the log: %+v", stats.Reclaim)
	}
	if stats.ReclaimWriteLocks != 0 {
		t.Fatalf("the reclaim took the write lock %d times while the snapshot held the log", stats.ReclaimWriteLocks)
	}
	if stats.LastError != "" {
		t.Errorf("the driver reports %q, want no failure", stats.LastError)
	}

	// The snapshot gives the log back: the reclaim writes it back. The
	// skipped attempt took no write lock, so the next round may reclaim.
	hold.resume()
	if err := <-done; err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	ackAll(t, d)
	d.maybeReclaim(context.Background())
	stats = d.Stats()
	if !stats.Reclaim.Done {
		t.Fatalf("the reclaim did not write the log back after the snapshot gave the log back: %+v", stats.Reclaim)
	}
	if stats.ReclaimWriteLocks != 1 {
		t.Fatalf("the reclaim took the write lock %d times, want one", stats.ReclaimWriteLocks)
	}

	// The log starts over: the next write opens a new generation of it.
	generation := d.Stats().Generation
	insert(t, db, "c")
	ackAll(t, d)
	if got := d.Stats().Generation; got == generation {
		t.Errorf("the log did not start over after the reclaim: %v", got)
	}
}

// newShrinkingDriver opens a driver on a database that shrinks when its rows
// are deleted.
func newShrinkingDriver(t *testing.T) (*Driver, *sql.DB, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "primary.db")
	dsn := path + "?_journal_mode=WAL"
	// The database shrinks when the rows are deleted: the file is cut when
	// the log is written back.
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec("PRAGMA auto_vacuum=FULL"); err != nil {
		t.Fatalf("auto_vacuum: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	d, err := Open(context.Background(), WithDSN(dsn), WithScanInterval(10*time.Millisecond))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	business := sql.OpenDB(d.Connector())
	t.Cleanup(func() { business.Close() })
	createTable(t, business)
	return d, business, path
}

// waitForBackfill waits until the log was written back to the given frame.
func waitForBackfill(t *testing.T, d *Driver, frames int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if d.Stats().BackfillFrames >= frames {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the log was written back to frame %d, want %d", d.Stats().BackfillFrames, frames)
}

// waitForFullBackfill waits until the log was written back entirely.
//
// The reader of such a log ignores the log and the next write starts a new
// generation of it.
func waitForFullBackfill(t *testing.T, d *Driver) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		stats := d.Stats()
		if stats.WALFrames > 0 && stats.BackfillFrames == stats.WALFrames {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	stats := d.Stats()
	t.Fatalf("the log was written back to frame %d of %d, want it written back entirely", stats.BackfillFrames, stats.WALFrames)
}

// waitForReclaim waits until the driver tried to give the space of the log
// back.
func waitForReclaim(t *testing.T, d *Driver) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if !d.Stats().Reclaim.At.IsZero() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the driver did not try to give the space of the log back")
}
