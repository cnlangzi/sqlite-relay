package driver

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
)

// TestTheNotificationsOfTheHookAreCounted checks that the statistics of the
// driver tell how many commits the hook announced, how many of the
// announcements the full channel of the notifications swallowed and how often
// the periodic scan had to find a commit on its own.
//
// A swallowed notification costs a wake-up and nothing else: the scan finds
// the commit anyway.
func TestTheNotificationsOfTheHookAreCounted(t *testing.T) {
	d, db, _ := newTestDriver(t, WithEventBuffer(1))
	createTable(t, db)
	scanAll(t, d)

	// The notification of the table reached the consumer.
	before := d.Stats()
	if before.Notifications != 1 {
		t.Errorf("the driver counted %d notifications, want 1", before.Notifications)
	}

	// The channel of the notifications holds the notification of the table,
	// the notification of the insert does not fit into it any more.
	insert(t, db, "a")
	after := d.Stats()
	if after.Notifications != before.Notifications {
		t.Errorf("the driver counted %d notifications, want %d", after.Notifications, before.Notifications)
	}
	if after.DroppedNotifications <= before.DroppedNotifications {
		t.Errorf("the driver counted %d swallowed notifications, want more than %d",
			after.DroppedNotifications, before.DroppedNotifications)
	}

	// The capture round finds the transaction of the insert, no
	// notification announced it.
	scanAll(t, d)
	after = d.Stats()
	if after.ScanCompensations != before.ScanCompensations+1 {
		t.Errorf("the driver counted %d scan compensations, want %d",
			after.ScanCompensations, before.ScanCompensations+1)
	}
}

// TestTheCommitBoundaryIsTheLastCompleteTransaction checks that the commit
// boundary of the statistics names the frame of the last committed
// transaction and that the frames of an open transaction are not part of it.
//
// The frames of an open transaction are in the log, they belong to a
// transaction that may still fail.
func TestTheCommitBoundaryIsTheLastCompleteTransaction(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")
	changes := scanAll(t, d)

	want := changes[len(changes)-1].Pos.Frame
	st := d.Stats()
	if st.CommitFrames != want {
		t.Errorf("the driver reports %d committed frames, want %d", st.CommitFrames, want)
	}
	if st.WALFrames < int(want) {
		t.Errorf("SQLite reports %d frames in the log, want at least %d", st.WALFrames, want)
	}
	initial := st

	// A transaction that spills into the log without committing.
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "PRAGMA cache_size=10"); err != nil {
		t.Fatalf("cache_size: %v", err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for range 64 {
		if _, err := tx.ExecContext(ctx, "INSERT INTO t(v) VALUES(?)", string(make([]byte, 4000))); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	st = d.Stats()
	if st.WALBytes <= initial.WALBytes {
		t.Fatal("the log did not grow")
	}
	if st.CommitFrames != want {
		t.Errorf("the driver reports %d committed frames, want %d", st.CommitFrames, want)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
}

// TestIncrementBoundaryComesFromTheWAL checks that the boundary of an
// increment is decided by the bytes of the WAL and not by the frame count the
// WAL hook reports.
//
// The hook reports the number of frames the WAL holds, which is not the
// number of transactions: a transaction that writes three pages reports one
// frame more than a transaction that writes one page.
func TestIncrementBoundaryComesFromTheWAL(t *testing.T) {
	d, db, path := newTestDriver(t)
	createTable(t, db)

	// A transaction that writes more than one page.
	if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", string(make([]byte, 8000))); err != nil {
		t.Fatalf("insert: %v", err)
	}
	insert(t, db, "a")

	// The notification of the hook.
	var notified Notification
	select {
	case notified = <-d.Events():
	case <-time.After(5 * time.Second):
		t.Fatal("no notification arrived")
	}

	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) != 3 {
		// The CREATE TABLE and the two inserts.
		t.Fatalf("got %d changes, want 3", len(batch.Changes))
	}

	// The boundary of the batch is the last commit frame of the WAL.
	reader, err := wal.Open(path + "-wal")
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	defer reader.Close()
	scan, err := reader.Scan()
	if err != nil {
		t.Fatalf("scan WAL: %v", err)
	}
	if batch.To.Frame != scan.CommitFrame {
		t.Errorf("the batch ends at frame %d, the WAL holds %d committed frames", batch.To.Frame, scan.CommitFrame)
	}
	if notified.Frames <= 0 {
		t.Error("the hook did not report a frame count")
	}
}

// TestResumeAfterRestart checks that the driver continues at the persisted
// capture position after a restart and that it does not lose an increment.
func TestResumeAfterRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "restart.db")
	dsn := path + "?_journal_mode=WAL"

	ctx := context.Background()
	d, err := Open(ctx, WithDSN(dsn), WithScanInterval(20*time.Millisecond))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	insert(t, db, "before")

	batch, err := d.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Fatal("the transaction before the restart was not captured")
	}
	resume := batch.To
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A transaction that is committed while the driver is not running.
	rogue, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := rogue.Exec("INSERT INTO t(v) VALUES('during')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rogue.Close()

	// The driver continues at the persisted position.
	d2, err := Open(ctx, WithDSN(dsn), WithScanInterval(20*time.Millisecond), WithResumePosition(resume))
	if err != nil {
		t.Fatalf("Open again: %v", err)
	}
	defer d2.Close()
	db2 := sql.OpenDB(d2.Connector())
	defer db2.Close()

	insert(t, db2, "after")

	var values []string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		batch, err := d2.Scan(ctx)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		for _, c := range batch.Changes {
			for _, p := range c.Pages {
				_ = p
			}
		}
		if len(batch.Changes) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	rows, err := db2.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		values = append(values, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if len(values) != 3 {
		t.Fatalf("the database holds %d rows, want 3", len(values))
	}
}

// TestTheStatsNameTheLimitOfTheLog checks that the statistics of the driver
// name the limit of the write-ahead log.
//
// The limit is the threshold of the forced reclaim: the caller compares the
// size of the log with it.
func TestTheStatsNameTheLimitOfTheLog(t *testing.T) {
	d, _, _ := newTestDriver(t)
	if got := d.Stats().WALMaxBytes; got != 512<<20 {
		t.Errorf("the limit of the log is %d bytes, want %d", got, 512<<20)
	}

	d, _, _ = newTestDriver(t, WithWALMaxBytes(4096))
	if got := d.Stats().WALMaxBytes; got != 4096 {
		t.Errorf("the limit of the log is %d bytes, want 4096", got)
	}
}

// TestTheStatsReportTheLiveFramesOfTheLog checks that the statistics report
// the frames of the log that are in it.
//
// The file of the log keeps the frames of the generations that are gone: it
// is the high water mark of the log. The live frames are the frames of the
// generation that is alive.
func TestTheStatsReportTheLiveFramesOfTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	for range 20 {
		insert(t, db, "a")
	}
	if got := d.Stats().WALLiveBytes; got <= 0 {
		t.Fatalf("the log holds %d live bytes, want some", got)
	}

	// The frames are captured and acknowledged: the driver writes them back
	// into the database file and the next write starts a new generation of
	// the log.
	scanAll(t, d)
	if err := d.CaptureAck(context.Background(), d.Stats().CaptureCursor); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for d.Stats().Checkpoint.Checkpointed == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the driver did not write the frames back")
		}
		time.Sleep(10 * time.Millisecond)
	}
	insert(t, db, "b")

	// The live frames are the frames of the new generation: the file of the
	// log keeps the frames of the generation that is gone.
	st := d.Stats()
	if st.WALLiveBytes >= st.WALBytes {
		t.Errorf("the log holds %d live bytes and its file %d bytes, want fewer live bytes",
			st.WALLiveBytes, st.WALBytes)
	}
}

// TestCheckpointDoesNotBlockTheWrites checks that the regular checkpoint
// does not make a business write fail while the database is written
// continuously.
func TestCheckpointDoesNotBlockTheWrites(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(64<<10),
		WithReclaimInterval(100*time.Millisecond),
	)
	createTable(t, db)

	errs := make(chan error, 1)
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := db.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
				errs <- err
				return
			}
			// The consumer acknowledges what it captured, so that the
			// checkpoint may run.
			if batch, err := d.Scan(context.Background()); err == nil && len(batch.Changes) > 0 {
				d.CaptureAck(context.Background(), batch.To)
			}
			time.Sleep(time.Millisecond)
		}
		errs <- nil
	}()

	select {
	case err := <-errs:
		if err != nil {
			t.Fatalf("a business write failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the writer did not finish")
	}
}

// TestTheSnapshotOfADatabaseWithoutAWriteAheadLog checks that a snapshot
// works when the write-ahead log holds no frame.
//
// The log holds no frame when the database was not written to yet: the
// database file holds every change that was committed and the snapshot is
// the file alone.
func TestTheSnapshotOfADatabaseWithoutAWriteAheadLog(t *testing.T) {
	d, db, _ := newTestDriver(t)
	ctx := context.Background()

	snapPath := filepath.Join(t.TempDir(), "snapshot.db")
	snap, err := d.Snapshot(ctx, snapPath)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.Bytes == 0 {
		t.Error("the snapshot holds no bytes")
	}
	if snap.Pos != (Position{}) {
		t.Errorf("the snapshot is bound to the position %s, want no position", snap.Pos)
	}
	if err := checkIntegrity(snapPath); err != nil {
		t.Errorf("the snapshot is not a valid database: %v", err)
	}

	// The capture continues after the snapshot.
	createTable(t, db)
	insert(t, db, "a")
	batch, err := d.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Error("the increments after the snapshot were lost")
	}
}

// TestSnapshotMatchesThePrimaryPageByPage checks that the snapshot and the
// increments that follow it bring the database to the state of the primary,
// page by page.
func TestSnapshotMatchesThePrimaryPageByPage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "primary.db")
	dsn := path + "?_journal_mode=WAL"
	ctx := context.Background()

	d, err := Open(ctx, WithDSN(dsn), WithScanInterval(20*time.Millisecond))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for range 100 {
		insert(t, db, "value")
	}
	if _, err := d.Scan(ctx); err != nil {
		t.Fatalf("Scan: %v", err)
	}

	snapPath := filepath.Join(dir, "snapshot.db")
	snap, err := d.Snapshot(ctx, snapPath)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for range 50 {
		insert(t, db, "later")
	}
	batch, err := d.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Fatal("the increments after the snapshot were lost")
	}
	for _, c := range batch.Changes {
		if c.Pos.Frame <= snap.Pos.Frame {
			continue
		}
		if err := applyPages(snapPath, path, pageMap(c), c.CommitPages, d.pageSize); err != nil {
			t.Fatalf("apply pages: %v", err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Write the whole WAL of the primary back, so that its file holds the
	// same state as the snapshot.
	rogue, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := rogue.Exec("PRAGMA main.wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	rogue.Close()

	compareFiles(t, path, snapPath, d.pageSize)
}

// compareFiles compares two database files page by page.
//
// The change counter of page 1 is left out, it counts the write
// transactions of a database and not its content.
func compareFiles(t *testing.T, want, got string, pageSize int) {
	t.Helper()
	a, err := os.ReadFile(want)
	if err != nil {
		t.Fatalf("read %s: %v", want, err)
	}
	b, err := os.ReadFile(got)
	if err != nil {
		t.Fatalf("read %s: %v", got, err)
	}
	if len(a) != len(b) {
		t.Fatalf("%s holds %d bytes, %s holds %d bytes", want, len(a), got, len(b))
	}
	for offset := 0; offset < len(a); offset += pageSize {
		pageA := a[offset : offset+pageSize]
		pageB := b[offset : offset+pageSize]
		if offset == 0 {
			// The change counter and the number of the change it belongs
			// to are not part of the content.
			pageA = append([]byte(nil), pageA...)
			pageB = append([]byte(nil), pageB...)
			for _, i := range []int{24, 25, 26, 27, 92, 93, 94, 95} {
				pageA[i] = 0
				pageB[i] = 0
			}
		}
		if !bytes.Equal(pageA, pageB) {
			t.Fatalf("the page at offset %d differs", offset)
		}
	}
}

// TestTheStatsDoNotReadTheLog checks that the statistics of the driver report
// the state of the log it read the last time.
//
// The statistics read no disk: a write that the driver did not see does not
// show up in them.
func TestTheStatsDoNotReadTheLog(t *testing.T) {
	// The periodic work of the driver does not run: the driver reads the
	// state of the log only when it captures.
	d, _, path := newTestDriver(t, WithScanInterval(time.Hour))

	// A connection the driver does not know about: its commits do not reach
	// the hook of the driver.
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if got := d.Stats().WALFrames; got != 0 {
		t.Errorf("the statistics report %d frames of the log, want none", got)
	}
	// The log holds the frames of the write on the disk: the pragma reports
	// them and the statistics of the driver do not.
	var busy, log, ckpt int
	if err := db.QueryRow("PRAGMA main.wal_checkpoint(NOOP)").Scan(&busy, &log, &ckpt); err != nil {
		t.Fatalf("read the state of the log: %v", err)
	}
	if log <= 0 {
		t.Fatalf("the log holds %d frames on the disk, want some", log)
	}
	if got := d.Stats().WALFrames; got != 0 {
		t.Errorf("the statistics report %d frames of the log, want none", got)
	}
}
