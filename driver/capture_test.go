package driver

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// testPageSize is the size of the pages of the databases of the tests.
const testPageSize = 4096

// waitForLogBytes waits until the frames of the write-ahead log hold at most
// the given number of bytes.
func waitForLogBytes(t *testing.T, d *Driver, limit int64) int64 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var size int64
	for time.Now().Before(deadline) {
		var err error
		size, err = d.walBytes(context.Background())
		if err == nil && size <= limit {
			return size
		}
		time.Sleep(10 * time.Millisecond)
	}
	return size
}

// TestTheDriverReclaimsTheLogOnItsOwnWhileItDoesNotCapture checks that the
// driver writes the frames of the log back while it does not capture.
//
// The log of a primary database that nobody watches has to stay as small as
// the log of a plain SQLite database.
func TestTheDriverReclaimsTheLogOnItsOwnWhileItDoesNotCapture(t *testing.T) {
	d, db, path := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.StopCapture()

	for range 50 {
		insert(t, db, "a")
		time.Sleep(2 * time.Millisecond)
	}

	// The frames went back into the database file and the next write
	// started a new generation of the log: the log does not grow with the
	// number of the transactions.
	size := waitForLogBytes(t, d, 32*testPageSize)
	if size > 32*testPageSize {
		t.Errorf("the log holds %d bytes, want at most %d", size, 32*testPageSize)
	}
	// The business sees its rows without the log.
	if rows := readRows(t, path); len(rows) != 50 {
		t.Errorf("the database holds %d rows, want 50", len(rows))
	}
}

// TestTheDriverCapturesNothingWhileItDoesNotCapture checks that the driver
// hands out no increments while it does not capture.
func TestTheDriverCapturesNothingWhileItDoesNotCapture(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.StopCapture()

	insert(t, db, "a")
	insert(t, db, "b")

	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) != 0 {
		t.Fatalf("the driver captured %d changes while it did not capture, want none", len(batch.Changes))
	}
}

// TestTheDriverDoesNotReportALostSnapshotWhileItDoesNotCapture checks that
// the reset of the log does not trouble a driver that captures nothing.
//
// The driver did not capture the frames of the log: it does not have to
// report that they are gone.
func TestTheDriverDoesNotReportALostSnapshotWhileItDoesNotCapture(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.StopCapture()

	insert(t, db, "a")
	// The frames of the log go back into the database file.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if d.Stats().Checkpoint.Checkpointed > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The next write starts a new generation of the log.
	insert(t, db, "b")

	if _, err := d.Scan(context.Background()); err != nil {
		t.Fatalf("Scan: %v", err)
	}
}

// TestTheDriverCapturesTheLogAfterTheCaptureStarts checks that the driver
// hands out the increments of the log once it captures again.
func TestTheDriverCapturesTheLogAfterTheCaptureStarts(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.StopCapture()

	insert(t, db, "a")
	insert(t, db, "b")

	d.StartCapture()
	changes := scanAll(t, d)
	if len(changes) != 3 {
		// The CREATE TABLE is a transaction of its own.
		t.Fatalf("the driver captured %d changes, want 3", len(changes))
	}
}

// TestTheDriverForgetsTheCursorWhenTheCaptureStops checks that the capture
// cursor and the acknowledged position are gone when the capture stops.
//
// The frames of the log are of no use to anybody until a baseline establishes
// a new boundary.
func TestTheDriverForgetsTheCursorWhenTheCaptureStops(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	scanAll(t, d)
	if err := d.CaptureAck(context.Background(), d.Stats().CaptureCursor); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}

	d.StopCapture()

	st := d.Stats()
	if st.CaptureCursor != (Position{}) {
		t.Errorf("the cursor is at %v, want the zero position", st.CaptureCursor)
	}
	if st.AckPosition != (Position{}) {
		t.Errorf("the acknowledged position is %v, want the zero position", st.AckPosition)
	}
	if d.Capturing() {
		t.Error("the driver captures after the capture stopped")
	}
}

// TestTheDriverKeepsTheCursorOfTheBaseline checks that the capture continues
// where the baseline of the stream ended.
//
// The boundary of the baseline is the anchor of the stream: it may not be
// given up when the capture starts.
func TestTheDriverKeepsTheCursorOfTheBaseline(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	insert(t, db, "a")
	d.StopCapture()

	// The baseline moves the cursor to the boundary of the snapshot.
	path := filepath.Join(t.TempDir(), "baseline.db")
	if _, err := d.Snapshot(context.Background(), path); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	cursor := d.Stats().CaptureCursor
	if cursor.Frame == 0 {
		t.Fatalf("the cursor is at the frame %d, want the boundary of the baseline", cursor.Frame)
	}

	d.StartCapture()

	if got := d.Stats().CaptureCursor; got != cursor {
		t.Errorf("the cursor is at %v, want %v", got, cursor)
	}
	if !d.Capturing() {
		t.Error("the driver does not capture after the capture started")
	}
}

// TestTheDefaultWALMaxIsHalfAGigabyte checks that the limit of the log has a
// default: a driver without a limit lets the log grow without a bound.
func TestTheDefaultWALMaxIsHalfAGigabyte(t *testing.T) {
	cfg := config{}.withDefaults()
	if cfg.WALMaxBytes != 512<<20 {
		t.Errorf("the limit of the log is %d bytes, want %d", cfg.WALMaxBytes, 512<<20)
	}
	// A limit that is not greater than zero is the default.
	cfg = config{WALMaxBytes: -1}.withDefaults()
	if cfg.WALMaxBytes != 512<<20 {
		t.Errorf("the limit of the log is %d bytes, want %d", cfg.WALMaxBytes, 512<<20)
	}
}

// TestTheDriverReclaimsTheLogThatGrewOverItsLimit checks that the driver
// gives the space of the log back when nobody consumes it.
//
// No consumer takes the increments of the log: the frames of the log are of
// no use to anybody and the driver writes them back into the database file.
func TestTheDriverReclaimsTheLogThatGrewOverItsLimit(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithWALMaxBytes(4*testPageSize),
	)
	createTable(t, db)

	// The business keeps writing: the log does not grow over its limit.
	for range 50 {
		insert(t, db, "a")
		time.Sleep(5 * time.Millisecond)
		size, err := d.walBytes(context.Background())
		if err != nil {
			t.Fatalf("the size of the log: %v", err)
		}
		if size > 32*testPageSize {
			t.Fatalf("the log holds %d bytes, want at most %d", size, 32*testPageSize)
		}
	}
	if !d.Stats().Reclaim.Done {
		t.Errorf("the driver did not reclaim the log: %+v", d.Stats().Reclaim)
	}
}

// TestTheDriverReclaimsTheLogWhenItIsFatal checks that a driver that does not
// trust its increments still gives the space of the log back.
//
// The frames that the driver captured cannot be trusted: the database they
// belong to can still take them back.
func TestTheDriverReclaimsTheLogWhenItIsFatal(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithWALMaxBytes(4*testPageSize),
	)
	createTable(t, db)

	// Somebody checkpointed the database behind the back of the driver: the
	// increments it captured cannot be trusted any more.
	d.mu.Lock()
	d.fatalErr = errors.New("the driver does not trust the increments it captured")
	d.mu.Unlock()

	// The business keeps writing: the log does not grow over its limit.
	for range 50 {
		insert(t, db, "a")
		time.Sleep(5 * time.Millisecond)
		size, err := d.walBytes(context.Background())
		if err != nil {
			t.Fatalf("the size of the log: %v", err)
		}
		if size > 32*testPageSize {
			t.Fatalf("the log holds %d bytes, want at most %d", size, 32*testPageSize)
		}
	}
	if !d.Stats().Reclaim.Done {
		t.Errorf("the driver did not reclaim the log: %+v", d.Stats().Reclaim)
	}
}

// TestTheDriverReportsTheLogThatItCannotReclaim checks that the driver
// reports a log that it cannot take back.
//
// A reader of the business holds its rows: the driver cannot hold the
// business and cannot write the frames back. The driver reports the
// situation in the error of the driver.
func TestTheDriverReportsTheLogThatItCannotReclaim(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithQuiescer(conn.NewGate()),
		WithScanInterval(20*time.Millisecond),
		WithWALMaxBytes(4*testPageSize),
		// The driver does not take the write lock over and over again: it
		// waits for the reclaim interval.
		WithReclaimInterval(time.Hour),
		// The stall budget is half of the busy timeout.
		WithBusyTimeout(200*time.Millisecond),
	)
	createTable(t, db)

	// A reader of the business holds its rows: the frames cannot be written
	// back into the database file.
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("the query returned no row")
	}

	for range 20 {
		insert(t, db, "a")
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st := d.Stats(); st.LastError != "" {
			if !strings.Contains(st.LastError, "the limit") {
				t.Fatalf("the driver reports %q, want the limit of the log", st.LastError)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("the driver did not report the log it cannot reclaim: %+v", d.Stats())
}

// TestTheLimitReclaimRetriesWhenAReaderHeldTheLog checks that a log over
// its limit is reclaimed after the reader that held it is gone.
//
// The reader holds the log: the reclaim gives up and the next attempt waits
// for the reclaim interval. The business writers are not blocked over and
// over again.
func TestTheLimitReclaimRetriesWhenAReaderHeldTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithQuiescer(conn.NewGate()),
		WithScanInterval(time.Hour),
		WithWALMaxBytes(4*testPageSize),
		WithReclaimInterval(time.Second),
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

	for range 20 {
		insert(t, db, "a")
	}

	d.maybeLimitReclaim(context.Background())
	st := d.Stats()
	if st.Reclaim.Done || !strings.Contains(st.Reclaim.Reason, "the checkpoint could not write the whole WAL back") {
		t.Fatalf("the reclaim did not give up while a reader held the log: %+v", st.Reclaim)
	}

	// The reader holds the log: the next rounds do not take the write lock
	// again. The reclaim waits for the interval.
	locks := st.ReclaimWriteLocks
	for range 5 {
		d.maybeLimitReclaim(context.Background())
	}
	if got := d.Stats().ReclaimWriteLocks; got != locks {
		t.Errorf("the reclaim took the write lock %d times in five rounds, want none", got-locks)
	}

	// The reader is gone: the reclaim writes the log back.
	rows.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d.maybeLimitReclaim(context.Background())
		if d.Stats().Reclaim.Done {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("the reclaim did not retry after the reader left: %+v", d.Stats().Reclaim)
}

// TestTheDriverKeepsTheFramesThatTheConsumerDidNotAcknowledge checks that
// the driver does not write back the frames of the log that a consumer did
// not acknowledge.
//
// The consumer takes the increments of the log and never acknowledges them:
// the log grows over its limit. The reclaim waits for the acknowledgement and
// gives up: the frames stay in the log, the consumer keeps them and the log
// does not break the stream of the segments.
func TestTheDriverKeepsTheFramesThatTheConsumerDidNotAcknowledge(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithWALMaxBytes(4*testPageSize),
		WithReclaimTimeout(time.Second),
	)
	createTable(t, db)
	// The consumer takes the increments of the log: the frames of the log are
	// of use to it.
	scanAll(t, d)
	generation := d.Stats().Generation

	// The business keeps writing: the log grows over its limit.
	for range 50 {
		insert(t, db, "a")
		time.Sleep(5 * time.Millisecond)
	}
	// The reclaim waits for the acknowledgement of the consumer and gives
	// up: the driver reports that it did not free the space.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && d.Stats().LastError == "" {
		time.Sleep(10 * time.Millisecond)
	}
	st := d.Stats()
	if st.Reclaim.Done {
		t.Fatalf("the driver wrote the frames of the log back: %+v", st.Reclaim)
	}
	if st.Reclaim.Frames != 0 {
		t.Errorf("the driver wrote %d frames back, want none", st.Reclaim.Frames)
	}
	if !strings.Contains(st.Reclaim.Reason, "the consumer acknowledged") {
		t.Errorf("the reason %q does not name the acknowledgement of the consumer", st.Reclaim.Reason)
	}
	if !strings.Contains(st.LastError, "the reclaim did not free the space") {
		t.Errorf("the driver reports %q, want the reclaim that did not free the space", st.LastError)
	}
	// The log was not reset: the frames of the log are still there.
	if st.Generation != generation {
		t.Errorf("the generation of the log is %v, want %v", st.Generation, generation)
	}
	// The next attempt waits for the reclaim interval: the business writers
	// are not blocked over and over again.
	d.mu.Lock()
	next := d.nextForce
	d.mu.Unlock()
	if !next.After(time.Now()) {
		t.Errorf("the next reclaim runs at %v, want a moment in the future", next)
	}
	// The frames of the log are still in the log: the scan does not report a
	// gap.
	if _, err := d.Scan(context.Background()); err != nil {
		t.Errorf("Scan: %v: %+v", err, d.Stats())
	}
}

// TestTheUnackedBytesOfTheLog checks that the driver reports the bytes of
// the log that the consumer did not acknowledge.
//
// The frames the consumer acknowledged are in its spool: the driver may write
// them back into the database file.
func TestTheUnackedBytesOfTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")

	// The consumer takes the increments and acknowledges them.
	changes := scanAll(t, d)
	if len(changes) == 0 {
		t.Fatal("the driver captured no changes")
	}
	if err := d.CaptureAck(context.Background(), changes[len(changes)-1].Pos); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
	st := d.Stats()
	if st.WALUnackedBytes != 0 {
		t.Errorf("the driver reports %d unacknowledged bytes, want none", st.WALUnackedBytes)
	}

	// The frames that are committed after the acknowledgement are not in the
	// spool yet.
	insert(t, db, "b")
	scanAll(t, d)
	st = d.Stats()
	if st.WALUnackedBytes <= 0 {
		t.Errorf("the driver reports %d unacknowledged bytes, want some", st.WALUnackedBytes)
	}
	if want := int64(st.WALFrames)*int64(d.pageSize) - int64(st.AckPosition.Frame)*int64(d.pageSize); st.WALUnackedBytes != want {
		t.Errorf("the driver reports %d unacknowledged bytes, want %d", st.WALUnackedBytes, want)
	}
}

// TestTheUnackedBytesOfTheLogWithAnAcknowledgementOfAnotherGeneration checks
// that the driver counts the whole log as unacknowledged when the
// acknowledgement belongs to another generation of the log.
//
// The frames of a new generation start over: the number of the old
// generation says nothing about them.
func TestTheUnackedBytesOfTheLogWithAnAcknowledgementOfAnotherGeneration(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")

	// The consumer acknowledges a generation of the log that is not the one
	// the driver reads.
	foreign := d.Stats().Generation
	foreign.Salt1++
	if err := d.CaptureAck(context.Background(), foreign); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
	st := d.Stats()
	if want := int64(st.WALFrames) * int64(d.pageSize); st.WALUnackedBytes != want {
		t.Errorf("the driver reports %d unacknowledged bytes, want %d", st.WALUnackedBytes, want)
	}
}

// TestTheUnackedBytesOfTheLogIsZeroWhenTheAcknowledgementCoversTheLog checks
// that the driver reports no unacknowledged bytes when the consumer
// acknowledged every frame of the log.
func TestTheUnackedBytesOfTheLogIsZeroWhenTheAcknowledgementCoversTheLog(t *testing.T) {
	d, db, _ := newTestDriver(t)
	createTable(t, db)
	insert(t, db, "a")

	// The consumer acknowledges more frames than the log holds.
	pos := d.Stats().Generation
	pos.Frame = uint64(d.Stats().WALFrames) + 100
	if err := d.CaptureAck(context.Background(), pos); err != nil {
		t.Fatalf("CaptureAck: %v", err)
	}
	if got := d.Stats().WALUnackedBytes; got != 0 {
		t.Errorf("the driver reports %d unacknowledged bytes, want none", got)
	}
}
