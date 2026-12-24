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
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
	"github.com/cnlangzi/sqlite-relay/internal/wal"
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

// TestCheckpointStaysBehindTheAckAfterTheWALRestarts checks that a restart
// of the WAL does not let a checkpoint write back frames of the new
// generation before the consumer acknowledges them.
//
// The capture cursor sees the restart on the next scan. Until then the
// acknowledgement of the generation that is gone still names a high frame.
func TestCheckpointStaysBehindTheAckAfterTheWALRestarts(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)
	insert(t, db, "a")
	ackAll(t, d)
	if _, err := d.Checkpoint(context.Background()); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	insert(t, db, "restart")
	if d.Stats().WALFrames == 0 {
		t.Fatal("the WAL did not restart")
	}
	for range 5 {
		if _, err := d.Checkpoint(context.Background()); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	}
	st := d.Stats()
	if st.BackfillFrames > 0 {
		t.Fatalf("the checkpoint wrote back %d frames of the new generation before the consumer acknowledged them", st.BackfillFrames)
	}

	d.CheckpointAfterCommit(context.Background())
	if got := d.Stats().BackfillFrames; got > 0 {
		t.Fatalf("the write-path checkpoint wrote back %d frames of the new generation before the consumer acknowledged them", got)
	}
}

// TestTheWritePathCheckpointDoesNotWaitOnEveryCommit checks that a consumer
// whose acknowledgement stays behind does not stall every later commit.
//
// The first commit that meets the checkpoint threshold waits for the
// acknowledgement. Later commits skip that wait until the acknowledgement
// moves, and they still leave the unacknowledged frames in the log.
func TestTheWritePathCheckpointDoesNotWaitOnEveryCommit(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)

	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'x'
	}
	value := string(payload)
	for d.Stats().WALLiveBytes < defaultCheckpointBytes {
		insert(t, db, value)
	}

	start := time.Now()
	d.CheckpointAfterCommit(context.Background())
	first := time.Since(start)
	if first < defaultCheckpointWait-time.Millisecond {
		t.Fatalf("the first write-path checkpoint took %v, want the wait for the acknowledgement", first)
	}
	if got := d.Stats().BackfillFrames; got > 0 {
		t.Fatalf("the write-path checkpoint wrote back %d frames before the consumer acknowledged them", got)
	}

	start = time.Now()
	for range 20 {
		d.CheckpointAfterCommit(context.Background())
	}
	later := time.Since(start)
	// The wait of the first checkpoint is the measure of the later ones: a
	// checkpoint that waits the full time every time takes twenty times the
	// first one.
	if later >= 5*first {
		t.Errorf("20 later write-path checkpoints took %v, want the wait skipped", later)
	}
	if got := d.Stats().BackfillFrames; got > 0 {
		t.Fatalf("a later write-path checkpoint wrote back %d frames before the consumer acknowledged them", got)
	}
}

// TestTheWritePathCheckpointSkipsTheCommitsThatHaveNoWork checks that a
// reader that holds the log does not make every commit run a checkpoint.
//
// The frames of the log wait for the reader: the checkpoint has nothing to
// write back. The commits that follow the first one skip the checkpoint
// until the backfill moves or the log grew by another checkpoint threshold.
func TestTheWritePathCheckpointSkipsTheCommitsThatHaveNoWork(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)

	// The reader holds the log.
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}

	fillWAL(t, d, db, defaultCheckpointBytes)
	ackAll(t, d)

	d.CheckpointAfterCommit(context.Background())
	ckpt := d.Stats().Checkpoint
	if ckpt.At.IsZero() || ckpt.Mode != "PASSIVE" {
		t.Fatalf("the write-path checkpoint did not run: %+v", ckpt)
	}

	for range 20 {
		d.CheckpointAfterCommit(context.Background())
	}
	if got := d.Stats().Checkpoint.At; !got.Equal(ckpt.At) {
		t.Errorf("the write-path checkpoint ran again at %v, want %v", got, ckpt.At)
	}
}

// TestTheWritePathCheckpointRunsAgainAfterTheReaderLeaves checks that the
// write path writes the log back once the reader that held it is gone.
//
// The reader held the frames of the log: the checkpoint could not write
// them back. The frames go back into the database file as soon as the reader
// gives its read mark back and the log grows by another threshold.
func TestTheWritePathCheckpointRunsAgainAfterTheReaderLeaves(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)

	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}

	fillWAL(t, d, db, defaultCheckpointBytes)
	ackAll(t, d)
	d.CheckpointAfterCommit(context.Background())
	st := d.Stats()
	if st.BackfillFrames >= st.WALFrames {
		t.Fatalf("the checkpoint wrote back %d of %d frames while a reader held the log", st.BackfillFrames, st.WALFrames)
	}

	// The reader gives the log back.
	rows.Close()
	ackAll(t, d)

	// The log grows by another threshold: the write path tries again.
	fillWAL(t, d, db, defaultCheckpointBytes)
	ackAll(t, d)
	d.CheckpointAfterCommit(context.Background())
	st = d.Stats()
	if st.BackfillFrames < st.WALFrames {
		t.Fatalf("the write-path checkpoint wrote back %d of %d frames", st.BackfillFrames, st.WALFrames)
	}

	// The next write starts a new generation of the log.
	before := st.WALFrames
	insert(t, db, "after")
	if got := d.Stats().WALFrames; got >= before {
		t.Errorf("the log holds %d frames after the write, want less than %d", got, before)
	}
}

// TestTheWritePathCheckpointTriesAgainAfterTheWALRestarts checks that the
// write path tries again in the generation that follows a restart of the WAL.
//
// The frames of the last try are gone with the generation they belonged to:
// the try that follows the restart has no baseline.
func TestTheWritePathCheckpointTriesAgainAfterTheWALRestarts(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
	)
	createTable(t, db)

	// The log grows past the threshold. The consumer does not acknowledge
	// it: the try waits for the acknowledgement and gives up.
	fillWAL(t, d, db, defaultCheckpointBytes)
	d.CheckpointAfterCommit(context.Background())
	gone := d.Stats().WALFrames

	// The frames go back into the database file and the next write starts
	// a new generation of the log.
	ackAll(t, d)
	if _, err := d.Checkpoint(context.Background()); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	insert(t, db, "restart")
	// The write path sees the log of the new generation: the baseline of
	// the last try is gone with the generation it belonged to.
	d.CheckpointAfterCommit(context.Background())

	// The new generation grows past the size of the old one, by less than
	// a checkpoint threshold.
	growWALFrames(t, d, db, gone+10)
	ackAll(t, d)
	d.CheckpointAfterCommit(context.Background())
	st := d.Stats()
	if st.BackfillFrames < st.WALFrames {
		t.Fatalf("the write-path checkpoint wrote back %d of %d frames", st.BackfillFrames, st.WALFrames)
	}
}

// fillWAL writes rows until the live WAL of the driver grew by the given
// size.
func fillWAL(t *testing.T, d *Driver, db *sql.DB, size int64) {
	t.Helper()
	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'x'
	}
	value := string(payload)
	from := d.Stats().WALLiveBytes
	for d.Stats().WALLiveBytes < from+size {
		insert(t, db, value)
	}
}

// growWALFrames writes rows until the WAL of the driver holds at least the
// given number of frames.
func growWALFrames(t *testing.T, d *Driver, db *sql.DB, frames int) {
	t.Helper()
	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'x'
	}
	value := string(payload)
	for d.Stats().WALFrames < frames {
		insert(t, db, value)
	}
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
	return queryRows(t, db)
}

// queryRows reads the rows of the table of a database.
func queryRows(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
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

// TestTheReclaimDoesNotStopTheReads checks that the reclaim leaves the
// reads of the business alone while it writes the log back.
func TestTheReclaimDoesNotStopTheReads(t *testing.T) {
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
	holds, _ := gate.counts()
	if holds != 0 {
		t.Errorf("the reclaim held the business %d times, want none", holds)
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

// TestTheReclaimGivesUpWhenAReaderHoldsTheLog checks that a reclaim that
// cannot write the whole log back because a reader holds it does not close
// the gate.
func TestTheReclaimGivesUpWhenAReaderHoldsTheLog(t *testing.T) {
	gate := &countingQuiescer{Quiescer: conn.NewGate()}
	d, db, _ := newTestDriver(t,
		WithQuiescer(gate),
		WithScanInterval(time.Hour),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(time.Hour),
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)

	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}
	insert(t, db, "a")
	ackAll(t, d)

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
	holds, _ := gate.counts()
	if holds != 0 {
		t.Errorf("the reclaim held the business %d times, want none", holds)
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
		WithReclaimInterval(time.Millisecond),
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)

	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}
	insert(t, db, "a")
	ackAll(t, d)

	d.maybeReclaim(context.Background())
	st := d.Stats()
	if st.Reclaim.Done {
		t.Errorf("the reclaim wrote the log back while a reader held it: %+v", st.Reclaim)
	}
	if !strings.Contains(st.Reclaim.Reason, "the checkpoint could not write the whole WAL back") {
		t.Errorf("the reclaim does not explain that a reader holds the log: %+v", st.Reclaim)
	}
	if st.LastError != "" {
		t.Errorf("the driver holds the error %q of a reclaim that gave up", st.LastError)
	}

	// The reader is gone: the reclaim writes the log back and the driver is
	// still not in trouble.
	rows.Close()
	time.Sleep(2 * time.Millisecond)
	d.maybeReclaim(context.Background())
	st = d.Stats()
	if !st.Reclaim.Done {
		t.Errorf("the reclaim did not write the log back: %+v", st.Reclaim)
	}
	if st.LastError != "" {
		t.Errorf("the driver holds the error %q after a reclaim that worked", st.LastError)
	}
}

// TestTheFailureOfTheLogThatGrewOverItsLimitIsOverWhenAReclaimWorks checks
// that the failure of a log that grew over its limit is over when a reclaim
// gives the space of the log back.
//
// The failure belongs to the reclaim: a reclaim that works ends it. The time
// of the failure stays.
func TestTheFailureOfTheLogThatGrewOverItsLimitIsOverWhenAReclaimWorks(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithWALMaxBytes(4*testPageSize),
		WithReclaimInterval(time.Millisecond),
		WithReclaimTimeout(time.Second),
	)
	createTable(t, db)
	// The consumer takes the increments of the log and acknowledges nothing:
	// the reclaim waits for the acknowledgement and gives up.
	scanAll(t, d)
	for range 20 {
		insert(t, db, "a")
	}

	d.maybeLimitReclaim(context.Background())
	st := d.Stats()
	if st.Reclaim.Done {
		t.Fatalf("the reclaim wrote the log back although the consumer acknowledged nothing: %+v", st.Reclaim)
	}
	if st.LastError == "" {
		t.Fatal("the driver does not report the log it cannot reclaim")
	}
	if !strings.Contains(st.LastError, "the reclaim did not free the space") {
		t.Errorf("the driver reports %q, want the log that did not shrink", st.LastError)
	}
	at := st.LastErrorAt
	if at.IsZero() {
		t.Fatal("the driver does not remember when the failure happened")
	}

	// The consumer acknowledges the frames: the reclaim gives the space of
	// the log back and the failure is over.
	ackAll(t, d)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		d.maybeLimitReclaim(context.Background())
		if d.Stats().Reclaim.Done {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st = d.Stats()
	if !st.Reclaim.Done {
		t.Fatalf("the reclaim did not give the space of the log back: %+v", st.Reclaim)
	}
	if st.LastError != "" {
		t.Errorf("the driver holds the failure %q although the reclaim worked", st.LastError)
	}
	if !st.LastErrorAt.Equal(at) {
		t.Errorf("the driver holds the time %v of the failure, want %v", st.LastErrorAt, at)
	}
}

// TestTheFailureOfTheLogThatGrewOverItsLimitIsOverWhenTheLogShrinks checks
// that the failure of a log that grew over its limit is over when the log is
// below its limit again.
//
// The frames that the consumer acknowledged are written back into the database
// file: the log starts over and the driver does not report a log it does not
// hold any more.
func TestTheFailureOfTheLogThatGrewOverItsLimitIsOverWhenTheLogShrinks(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithWALMaxBytes(4*testPageSize),
		WithReclaimInterval(time.Millisecond),
		WithReclaimTimeout(time.Second),
	)
	createTable(t, db)
	// The consumer takes the increments of the log and acknowledges nothing:
	// the reclaim waits for the acknowledgement and gives up.
	scanAll(t, d)
	for range 20 {
		insert(t, db, "a")
	}

	d.maybeLimitReclaim(context.Background())
	if st := d.Stats(); st.LastError == "" {
		t.Fatal("the driver does not report the log it cannot reclaim")
	}

	// The consumer acknowledges the frames: the checkpoint writes them back
	// and the next write starts a new generation of the log.
	ackAll(t, d)
	if _, err := d.runCheckpoint(context.Background()); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	insert(t, db, "a")

	d.maybeLimitReclaim(context.Background())
	if st := d.Stats(); st.LastError != "" {
		t.Errorf("the driver holds the failure %q although the log is below its limit", st.LastError)
	}
}

// TestTruncateLeavesARestartedWALAlone checks that a truncate does not
// shrink a WAL that a write restarted after the reclaim gave the write lock
// back.
//
// The new generation holds frames the consumer has not captured yet. A
// truncate that only compared the frame count would drop them: the new
// generation is smaller than the one that was reclaimed.
func TestTruncateLeavesARestartedWALAlone(t *testing.T) {
	d, db, path := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
		WithTruncateOnReclaim(true),
	)
	createTable(t, db)
	insert(t, db, "before")
	ackAll(t, d)

	hdr, err := wal.ReadHeader(path + "-wal")
	if err != nil {
		t.Fatalf("the WAL header: %v", err)
	}
	res, err := d.reclaim(context.Background(), false)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if !res.Done {
		t.Fatalf("the reclaim did not write the log back: %+v", res)
	}

	insert(t, db, "after")
	after, err := wal.ReadHeader(path + "-wal")
	if err != nil {
		t.Fatalf("the WAL header after the restart: %v", err)
	}
	if after.Salt1 == hdr.Salt1 && after.Salt2 == hdr.Salt2 {
		t.Fatal("the WAL did not restart")
	}
	log, err := d.walFrameCount(context.Background())
	if err != nil {
		t.Fatalf("the frame count: %v", err)
	}
	if log == 0 {
		t.Fatal("the restarted WAL holds no frame")
	}

	truncated, err := d.truncate(context.Background(), uint64(log)+10, hdr.Salt1, hdr.Salt2)
	if err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if truncated {
		t.Fatal("the truncate shrunk the generation that the write started")
	}
	got, err := d.walFrameCount(context.Background())
	if err != nil {
		t.Fatalf("the frame count: %v", err)
	}
	if got != log {
		t.Fatalf("the WAL holds %d frames, want %d", got, log)
	}

	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) == 0 {
		t.Fatal("the increment of the restarted WAL was lost")
	}
}

// TestTheTruncateDoesNotDropAWriteThatRunsDuringTheReclaim checks that a
// write that runs while the reclaim shrinks the WAL is still captured.
//
// SQLite restarts the WAL on that write. A truncate of the new generation
// drops the frames, and the capture never sees the increment.
func TestTheTruncateDoesNotDropAWriteThatRunsDuringTheReclaim(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(time.Hour),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
		WithTruncateOnReclaim(true),
		WithBusyTimeout(2*time.Second),
	)
	createTable(t, db)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var written atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t(v) VALUES('concurrent')"); err != nil {
				t.Errorf("insert: %v", err)
				return
			}
			written.Add(1)
			time.Sleep(time.Millisecond)
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	captured := 0
	for time.Now().Before(deadline) {
		batch, err := d.Scan(context.Background())
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("Scan: %v", err)
		}
		captured += len(batch.Changes)
		if len(batch.Changes) > 0 {
			if err := d.CaptureAck(context.Background(), batch.To); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("CaptureAck: %v", err)
			}
		}
		if _, err := d.reclaim(context.Background(), false); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("reclaim: %v", err)
		}
	}
	close(stop)
	wg.Wait()

	for {
		batch, err := d.Scan(context.Background())
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(batch.Changes) == 0 {
			break
		}
		captured += len(batch.Changes)
		if err := d.CaptureAck(context.Background(), batch.To); err != nil {
			t.Fatalf("CaptureAck: %v", err)
		}
	}

	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if written.Load() != int64(n) {
		t.Fatalf("the table holds %d rows, the writer committed %d", n, written.Load())
	}
	// The CREATE TABLE is a transaction of its own.
	if captured != n+1 {
		t.Fatalf("the capture handed out %d changes, the database holds %d rows", captured, n)
	}
}

// TestTheReclaimRetriesWhenAReaderHeldTheLog checks that a reclaim a reader
// held back runs again when the reclaim interval has passed.
//
// A reader that holds the log keeps the checkpoint from writing the whole log
// back. The reclaim gives up and the next attempt waits for the reclaim
// interval: the business writers are not blocked over and over again.
func TestTheReclaimRetriesWhenAReaderHeldTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithQuiescer(conn.NewGate()),
		WithScanInterval(time.Hour),
		WithReclaimBytes(1),
		WithReclaimInterval(200*time.Millisecond),
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)

	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}
	insert(t, db, "a")
	ackAll(t, d)

	d.maybeReclaim(context.Background())
	st := d.Stats()
	if st.Reclaim.Done {
		t.Fatalf("the reclaim wrote the log back while a reader held it: %+v", st.Reclaim)
	}
	if !strings.Contains(st.Reclaim.Reason, "the checkpoint could not write the whole WAL back") {
		t.Fatalf("the reclaim does not explain that a reader holds the log: %+v", st.Reclaim)
	}

	// The reader holds the log: the next rounds do not take the write lock
	// again. The reclaim waits for the interval.
	locks := st.ReclaimWriteLocks
	for range 5 {
		d.maybeReclaim(context.Background())
	}
	if got := d.Stats().ReclaimWriteLocks; got != locks {
		t.Errorf("the reclaim took the write lock %d times in five rounds, want none", got-locks)
	}

	// The reader is gone: the reclaim writes the log back.
	rows.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d.maybeReclaim(context.Background())
		if d.Stats().Reclaim.Done {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("the reclaim did not retry after the reader left: %+v", d.Stats().Reclaim)
}

// TestTheReclaimIgnoresTheHighWaterOfTheWALFile checks that a WAL file that
// stayed large after the live frames dropped does not trigger a reclaim on
// every tick.
func TestTheReclaimIgnoresTheHighWaterOfTheWALFile(t *testing.T) {
	d, db, path := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithReclaimBytes(32<<10),
		WithReclaimInterval(time.Hour),
		WithReclaimTimeout(5*time.Second),
	)
	createTable(t, db)

	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = 'x'
	}
	for range 40 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", string(payload)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	ackAll(t, d)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		info, err := os.Stat(path + "-wal")
		if err == nil && info.Size() > 32<<10 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	info, err := os.Stat(path + "-wal")
	if err != nil {
		t.Fatalf("stat the WAL: %v", err)
	}
	if info.Size() <= 32<<10 {
		t.Fatalf("the WAL file holds %d bytes, want more than the reclaim threshold", info.Size())
	}

	// A write after the frames were acknowledged lets SQLite restart the
	// WAL: the file keeps its high water mark, the live frames drop.
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ackAll(t, d)
		if _, err := d.Checkpoint(context.Background()); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		insert(t, db, "restart")
		ackAll(t, d)
		st := d.Stats()
		info, err = os.Stat(path + "-wal")
		if err != nil {
			t.Fatalf("stat the WAL: %v", err)
		}
		if info.Size() > 32<<10 && st.WALLiveBytes < 32<<10 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	st := d.Stats()
	info, err = os.Stat(path + "-wal")
	if err != nil {
		t.Fatalf("stat the WAL: %v", err)
	}
	if info.Size() <= 32<<10 {
		t.Fatalf("the WAL file holds %d bytes, want more than the reclaim threshold", info.Size())
	}
	if st.WALLiveBytes >= 32<<10 {
		t.Fatalf("the live WAL holds %d bytes, want less than the reclaim threshold", st.WALLiveBytes)
	}

	at := d.Stats().Reclaim.At
	time.Sleep(20 * 20 * time.Millisecond)
	if got := d.Stats().Reclaim.At; !got.Equal(at) {
		t.Errorf("the reclaim ran while the live WAL was small: %v then %v", at, got)
	}
}

// TestAReadRunsWhileTheReclaimWritesTheLogBack checks that a new read does
// not wait for the gate while a reclaim runs and another reader holds the
// log.
func TestAReadRunsWhileTheReclaimWritesTheLogBack(t *testing.T) {
	gate := conn.NewGate()
	d, db, _ := newTestDriver(t,
		WithQuiescer(gate),
		WithScanInterval(time.Hour),
		WithReclaimBytes(1),
		WithReclaimInterval(time.Hour),
		WithBusyTimeout(2*time.Second),
	)
	createTable(t, db)

	held, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer held.Close()
	if !held.Next() {
		t.Fatal("the query returned no row")
	}
	insert(t, db, "a")
	ackAll(t, d)

	done := make(chan reclaimResult, 1)
	go func() {
		res, err := d.reclaim(context.Background(), false)
		if err != nil {
			t.Errorf("reclaim: %v", err)
		}
		done <- res
	}()
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("the read waited for the reclaim: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the reclaim did not return")
	}
}
