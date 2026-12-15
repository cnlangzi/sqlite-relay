package driver

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// TestBackfillNeverPassesAck is the core invariant of the driver: SQLite
// must never write back more frames than the consumer has acknowledged.
//
// As long as that holds, SQLite cannot reset the WAL and overwrite frames
// the consumer has not persisted yet.
func TestBackfillNeverPassesAck(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		// Keep the WAL bounded, the test writes for a few seconds.
		WithReclaimBytes(1<<20),
		WithReclaimInterval(100*time.Millisecond),
	)
	createTable(t, db)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			batch, err := d.Scan(context.Background())
			if err != nil {
				return
			}
			if len(batch.Changes) > 0 {
				// The acknowledgement is delayed, so the backfill has to
				// wait for it.
				time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
				if err := d.CaptureAck(context.Background(), batch.To); err != nil {
					return
				}
			}
			time.Sleep(time.Duration(rand.Intn(5)) * time.Millisecond)
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := d.Stats()
		// A negative backfill count means that SQLite could not report the
		// state of the WAL, there is nothing to compare then.
		if st.BackfillFrames >= 0 &&
			st.AckPosition.Salt1 == st.CaptureCursor.Salt1 && st.AckPosition.Salt2 == st.CaptureCursor.Salt2 {
			if uint64(st.BackfillFrames) > st.AckPosition.Frame {
				close(stop)
				wg.Wait()
				t.Fatalf("nBackfill %d is ahead of the acknowledged frame %d", st.BackfillFrames, st.AckPosition.Frame)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
}

// TestCheckpointStaysBehindTheAck checks that a checkpoint does not write
// back frames the consumer has not acknowledged.
func TestCheckpointStaysBehindTheAck(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		// The reclaim must not interfere with the measurement.
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)
	insert(t, db, "a")

	// Capture the transaction but do not acknowledge it.
	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Fatal("the transaction was not captured")
	}

	for range 5 {
		if _, err := d.Checkpoint(context.Background()); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	}
	st := d.Stats()
	if st.BackfillFrames > 0 {
		t.Fatalf("the checkpoint wrote back %d frames that were not acknowledged", st.BackfillFrames)
	}

	// The frames are written back once the consumer acknowledges them.
	if err := d.CaptureAck(context.Background(), batch.To); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := d.Checkpoint(context.Background()); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if d.Stats().BackfillFrames > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the acknowledged frames were never written back")
}

// TestReclaimKeepsTheWALBounded checks that the WAL space is given back to
// SQLite while the consumer keeps up.
func TestReclaimKeepsTheWALBounded(t *testing.T) {
	d, db, path := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(256<<10),
		WithReclaimInterval(200*time.Millisecond),
		WithReclaimTimeout(5*time.Second),
	)
	createTable(t, db)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", fmt.Sprintf("value-%d", i)); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			batch, err := d.Scan(context.Background())
			if err != nil {
				return
			}
			if len(batch.Changes) > 0 {
				if err := d.CaptureAck(context.Background(), batch.To); err != nil {
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// The WAL has to be reset again and again, otherwise it grows without
	// bound.
	var minSize, maxSize int64 = -1, 0
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		info, err := os.Stat(path + "-wal")
		if err != nil {
			continue
		}
		if minSize < 0 || info.Size() < minSize {
			minSize = info.Size()
		}
		if info.Size() > maxSize {
			maxSize = info.Size()
		}
	}
	close(stop)
	wg.Wait()

	if maxSize <= 0 {
		t.Fatal("the WAL never grew")
	}
	if minSize < 0 {
		t.Fatal("the size of the WAL was never observed")
	}
	if minSize*4 > maxSize {
		t.Fatalf("the WAL was never reset: it stayed between %d and %d bytes", minSize, maxSize)
	}
}

// TestTruncateStartsANewGeneration checks that the WAL can be shrunk and
// that the increments continue in the new generation.
func TestTruncateStartsANewGeneration(t *testing.T) {
	d, db, path := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(50*time.Millisecond),
		WithReclaimTimeout(5*time.Second),
		WithTruncateOnReclaim(true),
	)
	createTable(t, db)
	insert(t, db, "a")

	// Acknowledge everything so that the reclaim may run.
	for {
		batch, err := d.Scan(context.Background())
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(batch.Changes) == 0 {
			break
		}
		if err := d.CaptureAck(context.Background(), batch.To); err != nil {
			t.Fatalf("CaptureAck: %v", err)
		}
	}

	// Wait for the WAL to be truncated.
	deadline := time.Now().Add(5 * time.Second)
	truncated := false
	for time.Now().Before(deadline) {
		info, err := os.Stat(path + "-wal")
		if err == nil && info.Size() == 0 {
			truncated = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !truncated {
		info, _ := os.Stat(path + "-wal")
		size := int64(-1)
		if info != nil {
			size = info.Size()
		}
		st := d.Stats()
		t.Fatalf("the WAL was not truncated, its size is %d; reclaim=%+v ckpt=%+v cursor=%v ack=%v", size, st.Reclaim, st.Checkpoint, st.CaptureCursor, st.AckPosition)
	}

	// The increments continue in the new generation.
	before := d.cursorPosition()
	insert(t, db, "b")
	changes := scanAll(t, d)
	if len(changes) == 0 {
		t.Fatal("the increment after the truncate was lost")
	}
	if changes[len(changes)-1].Pos.Salt1 == before.Salt1 && changes[len(changes)-1].Pos.Salt2 == before.Salt2 {
		t.Error("the increment was not reported in the new generation")
	}
}

// TestAbandonWritesTheLogBackIntoTheDatabaseFile checks that the abandon
// writes the whole log back into the database file, that the log holds no
// frame afterwards and that the capture continues in the new generation of
// the log.
func TestAbandonWritesTheLogBackIntoTheDatabaseFile(t *testing.T) {
	d, db, path := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		// The reclaim must not interfere with the measurement.
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)
	insert(t, db, "a")
	insert(t, db, "b")
	// The transactions are captured but not acknowledged: the abandon gives
	// them up.
	scanAll(t, d)
	before := d.cursorPosition()

	if err := d.Abandon(context.Background()); err != nil {
		t.Fatalf("Abandon: %v", err)
	}

	// The rows are in the database file: a copy of the file holds them.
	copied := filepath.Join(t.TempDir(), "copy.db")
	if err := copyFile(path, copied); err != nil {
		t.Fatalf("copy the database: %v", err)
	}
	if rows := readRows(t, copied); len(rows) != 2 {
		t.Fatalf("the copy of the database holds %d rows, want 2", len(rows))
	}

	// The log holds no frame.
	info, err := os.Stat(path + "-wal")
	if err != nil {
		t.Fatalf("stat the log: %v", err)
	}
	if info.Size() != 0 {
		t.Errorf("the log holds %d bytes after the abandon, want none", info.Size())
	}

	// The capture continues in the new generation of the log. The scan fails
	// when the driver reports that a new snapshot is required.
	insert(t, db, "c")
	changes := scanAll(t, d)
	if len(changes) == 0 {
		t.Fatal("the increment after the abandon was lost")
	}
	last := changes[len(changes)-1].Pos
	if last.Salt1 == before.Salt1 && last.Salt2 == before.Salt2 {
		t.Error("the increment after the abandon was not reported in the new generation")
	}
}

// TestAbandonReportsTheLogThatAReaderHolds checks that the abandon reports a
// log that a reader holds.
//
// A reader holds the log: the frames are written back into the database file
// but the file cannot be shrunk.
func TestAbandonReportsTheLogThatAReaderHolds(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(10*time.Millisecond),
		// The reclaim must not interfere with the measurement.
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)
	// The reader holds the log. The read mark is taken when the first row
	// is fetched.
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}
	insert(t, db, "a")
	scanAll(t, d)
	before := d.cursorPosition()

	if err := d.Abandon(context.Background()); err != nil {
		t.Fatalf("Abandon: %v", err)
	}
	st := d.Stats()
	if !st.Reclaim.Done {
		t.Errorf("the reclaim reports that the log was not written back: %+v", st.Reclaim)
	}
	if st.Reclaim.Truncated {
		t.Errorf("the reclaim reports that the log was shrunk: %+v", st.Reclaim)
	}
	if !strings.Contains(st.Reclaim.Reason, "reader") {
		t.Errorf("the reclaim does not explain that a reader holds the log: %+v", st.Reclaim)
	}
	// The log was not shrunk: the capture continues in the generation the
	// log is in.
	if got := d.cursorPosition(); got != before {
		t.Errorf("the capture cursor is %v, want %v", got, before)
	}
}

// TestSnapshotIsValidAndComplete checks that a snapshot is a valid database
// and that the increments after it bring the database up to date.
func TestSnapshotIsValidAndComplete(t *testing.T) {
	d, db, path := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for i := range 50 {
		insert(t, db, fmt.Sprintf("value-%d", i))
	}
	scanAll(t, d)

	dir := t.TempDir()
	snapPath := filepath.Join(dir, "snapshot.db")
	snap, err := d.Snapshot(context.Background(), snapPath)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.Pos.Frame == 0 {
		t.Fatal("the snapshot is not bound to a position")
	}
	if err := checkIntegrity(snapPath); err != nil {
		t.Fatalf("the snapshot is not a valid database: %v", err)
	}

	// The increments after the snapshot.
	for i := range 20 {
		insert(t, db, fmt.Sprintf("later-%d", i))
	}
	batch, err := d.Scan(context.Background())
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

	// The result has to hold the same rows as the primary.
	got := readRows(t, snapPath)
	want := readRows(t, path)
	if len(got) != len(want) {
		t.Fatalf("the snapshot holds %d rows, the primary holds %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d is %q in the snapshot and %q in the primary", i, got[i], want[i])
		}
	}
}

// TestSnapshotSurvivesAConcurrentWrite checks that a snapshot is not torn
// when the database is written while it is taken.
func TestSnapshotSurvivesAConcurrentWrite(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	for i := range 20 {
		insert(t, db, fmt.Sprintf("value-%d", i))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5000 {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t(v) VALUES('noise')"); err != nil {
				return
			}
			// Keep the database small, the snapshot copies it.
			time.Sleep(time.Millisecond)
		}
	}()

	dir := t.TempDir()
	for i := range 5 {
		snapPath := filepath.Join(dir, fmt.Sprintf("snapshot-%d.db", i))
		snap, err := d.Snapshot(context.Background(), snapPath)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("Snapshot: %v", err)
		}
		if err := checkIntegrity(snapPath); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("the snapshot is not a valid database: %v", err)
		}
		if snap.Pos.Frame == 0 {
			close(stop)
			wg.Wait()
			t.Fatal("the snapshot is not bound to a position")
		}
	}
	close(stop)
	wg.Wait()
}

// pageMap turns the pages of a change into a map.
func pageMap(c Change) map[uint32][]byte {
	m := make(map[uint32][]byte, len(c.Pages))
	for _, p := range c.Pages {
		m[p.Pgno] = p.Data
	}
	return m
}

// readRows reads the rows of the table of a database.
func readRows(t *testing.T, path string) []string {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query %s: %v", path, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// countingQuiescer counts the holds of the driver.
type countingQuiescer struct {
	conn.Quiescer
	mu       sync.Mutex
	holds    int
	released int
}

// Hold stops the business connections and counts the call.
func (q *countingQuiescer) Hold(ctx context.Context) (func(), error) {
	release, err := q.Quiescer.Hold(ctx)
	q.mu.Lock()
	q.holds++
	q.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return func() {
		q.mu.Lock()
		q.released++
		q.mu.Unlock()
		release()
	}, nil
}

// counts returns the number of the holds and of the releases.
func (q *countingQuiescer) counts() (int, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.holds, q.released
}

// TestTheReclaimStopsTheReads checks that the reclaim holds the reads of
// the business back while it writes the log back.
//
// A reader holds a read mark on the log: a checkpoint that runs while a
// reader is there cannot write the whole log back.
func TestTheReclaimStopsTheReads(t *testing.T) {
	gate := &countingQuiescer{Quiescer: conn.NewGate()}
	d, db, _ := newTestDriver(t,
		WithQuiescer(gate),
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(time.Hour),
		WithReclaimTimeout(5*time.Second),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)

	res, err := d.reclaim(context.Background(), false)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	holds, released := gate.counts()
	if holds == 0 {
		t.Fatal("the reclaim did not hold the business")
	}
	if released != holds {
		t.Errorf("the reclaim gave the hold back %d times, want %d", released, holds)
	}
	if !res.Done {
		t.Errorf("the reclaim did not write the log back: %+v", res)
	}
}

// TestTheReclaimKeepsTheGateOfTheCallerClosed checks that the reclaim does
// not open a gate that the caller closed.
//
// The gate belongs to the caller: the reclaim borrows it and gives it back
// the way it found it.
func TestTheReclaimKeepsTheGateOfTheCallerClosed(t *testing.T) {
	gate := &countingQuiescer{Quiescer: conn.NewGate()}
	d, db, _ := newTestDriver(t,
		WithQuiescer(gate),
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(time.Hour),
		WithReclaimTimeout(5*time.Second),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)

	if err := gate.Quiesce(context.Background()); err != nil {
		t.Fatalf("Quiesce: %v", err)
	}
	defer gate.Resume()

	res, err := d.reclaim(context.Background(), false)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if !res.Done {
		t.Errorf("the reclaim did not write the log back: %+v", res)
	}
	if !gate.Quiesced() {
		t.Error("the reclaim opened the gate of the caller")
	}
}

// TestTheQuiesceDoesNotWaitForTheReadPin checks that the read pin of the
// driver does not hold a quiesce of the business back.
//
// The pin is a read transaction of the driver: it holds a read mark on the
// log, but it belongs to the driver and not to the business.
func TestTheQuiesceDoesNotWaitForTheReadPin(t *testing.T) {
	gate := conn.NewGate()
	d, db, _ := newTestDriver(t, WithQuiescer(gate), WithScanInterval(10*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")

	// The driver takes a read pin and keeps it: the consumer does not
	// acknowledge the frames of the log.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d.ckptMu.Lock()
		pinned := d.pin != nil
		d.ckptMu.Unlock()
		if pinned {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := gate.Quiesce(ctx); err != nil {
		t.Fatalf("the quiesce waited for the read pin: %v", err)
	}
}

// TestTheReclaimGivesTheHoldBackWhenItGivesUp checks that a reclaim that
// cannot hold the business in time does not leave the gate closed.
//
// A reader that holds its rows open longer than the stall budget blocks the
// hold: the reclaim gives up and the business continues.
func TestTheReclaimGivesTheHoldBackWhenItGivesUp(t *testing.T) {
	gate := &countingQuiescer{Quiescer: conn.NewGate()}
	d, db, _ := newTestDriver(t,
		WithQuiescer(gate),
		WithScanInterval(time.Hour),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(time.Hour),
		// The stall budget is half of the busy timeout.
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)

	// A reader that holds its rows open: the hold cannot drain.
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	res, err := d.reclaim(context.Background(), false)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if res.Done {
		t.Errorf("the reclaim wrote the log back while a reader held it: %+v", res)
	}
	if gate.Quiesced() {
		t.Error("the reclaim left the gate closed")
	}
}

// TestTheReclaimThatGaveUpIsNotTheErrorOfTheDriver checks that a reclaim that
// gave up does not stay in the error of the driver.
//
// The business was busy: the reclaim gave up and the log is given back on the
// next round. The driver is not in trouble, the outcome of the attempt is
// reported in the statistics of the reclaim.
func TestTheReclaimThatGaveUpIsNotTheErrorOfTheDriver(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithQuiescer(conn.NewGate()),
		WithScanInterval(time.Hour),
		// The reclaim runs on every round: the test drives it.
		WithReclaimBytes(1),
		// The stall budget is half of the busy timeout.
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)

	// A reader that holds its rows open: the hold cannot drain.
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	d.maybeReclaim(context.Background())
	st := d.Stats()
	if st.Reclaim.Done {
		t.Errorf("the reclaim wrote the log back while a reader held it: %+v", st.Reclaim)
	}
	if !strings.Contains(st.Reclaim.Reason, "the business could not be held in time") {
		t.Errorf("the reclaim does not explain that the business was busy: %+v", st.Reclaim)
	}
	if st.LastError != "" {
		t.Errorf("the driver holds the error %q of a reclaim that gave up", st.LastError)
	}

	// The reader is gone: the reclaim writes the log back and the driver is
	// still not in trouble.
	rows.Close()
	d.maybeReclaim(context.Background())
	st = d.Stats()
	if !st.Reclaim.Done {
		t.Errorf("the reclaim did not write the log back: %+v", st.Reclaim)
	}
	if st.LastError != "" {
		t.Errorf("the driver holds the error %q after a reclaim that worked", st.LastError)
	}
}
