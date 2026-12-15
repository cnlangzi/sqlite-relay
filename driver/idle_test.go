package driver

import (
	"context"
	"errors"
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

// TestTheDriverReclaimsTheLogOnItsOwnWhileItIsIdle checks that the driver
// writes the frames of the log back while no consumer acknowledges the
// capture.
//
// The log of a primary database that nobody watches has to stay as small as
// the log of a plain SQLite database.
func TestTheDriverReclaimsTheLogOnItsOwnWhileItIsIdle(t *testing.T) {
	d, db, path := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.SetIdle(true)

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

// TestTheDriverCapturesNothingWhileItIsIdle checks that the driver hands out
// no increments while no consumer acknowledges the capture.
func TestTheDriverCapturesNothingWhileItIsIdle(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.SetIdle(true)

	insert(t, db, "a")
	insert(t, db, "b")

	batch, err := d.Scan(context.Background())
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(batch.Changes) != 0 {
		t.Fatalf("the driver captured %d changes while it was idle, want none", len(batch.Changes))
	}
}

// TestTheDriverDoesNotReportALostSnapshotWhileItIsIdle checks that the
// reset of the log does not trouble a driver that captures nothing.
//
// The driver did not capture the frames of the log: it does not have to
// report that they are gone.
func TestTheDriverDoesNotReportALostSnapshotWhileItIsIdle(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.SetIdle(true)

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

// TestTheDriverCapturesTheLogAfterItLeavesTheIdleMode checks that the driver
// hands out the increments of the log once a consumer acknowledges the
// capture again.
func TestTheDriverCapturesTheLogAfterItLeavesTheIdleMode(t *testing.T) {
	d, db, _ := newTestDriver(t, WithScanInterval(20*time.Millisecond))
	createTable(t, db)
	d.SetIdle(true)

	insert(t, db, "a")
	insert(t, db, "b")

	d.SetIdle(false)
	changes := scanAll(t, d)
	if len(changes) != 3 {
		// The CREATE TABLE is a transaction of its own.
		t.Fatalf("the driver captured %d changes, want 3", len(changes))
	}
}

// TestTheDefaultWALLimitIsOneGigabyte checks that the limit of the log has a
// default: a driver without a limit lets the log grow without a bound.
func TestTheDefaultWALLimitIsOneGigabyte(t *testing.T) {
	cfg := config{}.withDefaults()
	if cfg.WALLimitBytes != 1<<30 {
		t.Errorf("the limit of the log is %d bytes, want %d", cfg.WALLimitBytes, 1<<30)
	}
	// A limit that is not greater than zero is the default.
	cfg = config{WALLimitBytes: -1}.withDefaults()
	if cfg.WALLimitBytes != 1<<30 {
		t.Errorf("the limit of the log is %d bytes, want %d", cfg.WALLimitBytes, 1<<30)
	}
}

// TestTheDriverReclaimsTheLogThatGrewOverItsLimit checks that the driver
// gives the space of the log back without waiting for the acknowledgement of
// the consumer.
//
// The consumer does not acknowledge the capture: the log grows until it is
// over its limit. The primary database comes first.
func TestTheDriverReclaimsTheLogThatGrewOverItsLimit(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithWALLimitBytes(4*testPageSize),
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
		WithWALLimitBytes(4*testPageSize),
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
// business and cannot write the frames back. The driver does not take the
// write lock over and over again: it waits for the reclaim interval and it
// reports the situation instead.
func TestTheDriverReportsTheLogThatItCannotReclaim(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithQuiescer(conn.NewGate()),
		WithScanInterval(20*time.Millisecond),
		WithWALLimitBytes(4*testPageSize),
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

// TestTheDriverReportsTheLostFramesAfterAForcedReclaim checks that the
// driver reports the frames it did not capture when the log is reclaimed
// without waiting for the acknowledgement of the consumer.
//
// The frames that the consumer did not acknowledge are lost: the consumer
// needs a new baseline.
func TestTheDriverReportsTheLostFramesAfterAForcedReclaim(t *testing.T) {
	d, db, _ := newTestDriver(t,
		WithScanInterval(20*time.Millisecond),
		WithWALLimitBytes(4*testPageSize),
	)
	createTable(t, db)
	// The driver captures the first transactions: the generation of the log
	// is known and the frames that are lost are reported.
	scanAll(t, d)

	// The business keeps writing: the log grows over its limit and the
	// driver reclaims it without waiting for the acknowledgement of the
	// consumer.
	for range 50 {
		insert(t, db, "a")
		time.Sleep(5 * time.Millisecond)
	}
	if !d.Stats().Reclaim.Done {
		t.Errorf("the driver did not reclaim the log: %+v", d.Stats().Reclaim)
	}
	// The next write starts a new generation of the log.
	insert(t, db, "a")

	// The frames that the driver did not capture are gone: the consumer
	// needs a new baseline.
	if _, err := d.Scan(context.Background()); !errors.Is(err, ErrSnapshotRequired) {
		t.Errorf("Scan: %v, want %v: %+v", err, ErrSnapshotRequired, d.Stats())
	}
}
