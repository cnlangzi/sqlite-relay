package store

import (
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
)

// slowQuery is a query that takes longer than the threshold of the log of
// the slow statements.
const slowQuery = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 100000) SELECT count(*) FROM c"

// createTableWithThePool creates the table the tests write to.
//
// The table is created outside of the batch writer: the counters of the
// writer hold the write transactions of the business only.
func createTableWithThePool(t *testing.T, st *Store) {
	t.Helper()
	if _, err := st.write.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create the table: %v", err)
	}
}

// filesOf returns the names of the files of a directory.
func filesOf(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// writeOne hands a write transaction to the writer and waits for it.
func writeOne(t *testing.T, st *Store) {
	t.Helper()
	ticket, err := st.Write(context.Background(), func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
}

// TestTheStatsOfAFreshStoreAreZero checks that a store that ran nothing
// reports nothing.
//
// The statistics are read in memory: the files of the database are the same
// before and after the call.
func TestTheStatsOfAFreshStoreAreZero(t *testing.T) {
	// The driver runs its round in the background and the round writes to
	// the database. The round has nothing to do with the statistics.
	st, path := newTestStore(t, WithScanInterval(time.Hour))
	before := filesOf(t, filepath.Dir(path))

	got := st.Stats()

	if got.Writes != 0 {
		t.Errorf("the snapshot holds %d write transactions, want none", got.Writes)
	}
	if got.Reads != 0 {
		t.Errorf("the snapshot holds %d queries, want none", got.Reads)
	}
	if got.WriteRate != 0 {
		t.Errorf("the write rate is %v, want none", got.WriteRate)
	}
	if got.ReadRate != 0 {
		t.Errorf("the read rate is %v, want none", got.ReadRate)
	}
	if got.Slow != (SlowStats{}) {
		t.Errorf("the snapshot holds the slow statements %+v, want none", got.Slow)
	}
	if got.Uptime < 0 {
		t.Errorf("the uptime is %v, want no negative time", got.Uptime)
	}

	after := filesOf(t, filepath.Dir(path))
	if !slices.Equal(before, after) {
		t.Errorf("the statistics changed the files of the database: %v, want %v", after, before)
	}
}

// TestTheStatsCountTheWritesAndTheReads checks that the snapshot counts the
// write transactions and the queries of the business.
func TestTheStatsCountTheWritesAndTheReads(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	// Three write transactions, one batch each.
	for range 3 {
		writeOne(t, st)
	}

	// A query and a row.
	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
	var n int
	if err := st.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatalf("the row failed: %v", err)
	}

	got := st.Stats()
	if got.Writes != 3 {
		t.Errorf("the snapshot holds %d write transactions, want 3", got.Writes)
	}
	if got.Batch.Batches != 3 {
		t.Errorf("the writer dispatched %d batches, want 3", got.Batch.Batches)
	}
	if got.Reads != 2 {
		t.Errorf("the snapshot holds %d queries, want 2", got.Reads)
	}
}

// TestTheStatsDoNotCountTheQueriesOfATransaction checks that the queries of
// a write transaction are no queries of the business.
//
// The business has two read entries: the query and the row.
func TestTheStatsDoNotCountTheQueriesOfATransaction(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		if _, err := tx.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
			return err
		}
		var n int
		return tx.QueryRow("SELECT count(*) FROM t").Scan(&n)
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}

	if got := st.Stats().Reads; got != 0 {
		t.Errorf("the snapshot holds %d queries, want none", got)
	}
}

// TestTheStatsRateTheWindow checks that the rates of the snapshot hold the
// events of the window.
func TestTheStatsRateTheWindow(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	// The baseline: the window starts here.
	base := st.Stats()

	// Two write transactions and three queries.
	for range 2 {
		writeOne(t, st)
	}
	for range 3 {
		rows, err := st.Query(ctx, "SELECT count(*) FROM t")
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("close the rows: %v", err)
		}
	}

	// The window is full after a second.
	time.Sleep(1100 * time.Millisecond)

	got := st.Stats()
	if got.Writes-base.Writes != 2 {
		t.Errorf("the window holds %d write transactions, want 2", got.Writes-base.Writes)
	}
	if got.Reads-base.Reads != 3 {
		t.Errorf("the window holds %d queries, want 3", got.Reads-base.Reads)
	}
	if n := got.WriteRate * got.Interval.Seconds(); math.Abs(n-2) > 0.001 {
		t.Errorf("the window holds %v write transactions per second, want 2", n)
	}
	if n := got.ReadRate * got.Interval.Seconds(); math.Abs(n-3) > 0.001 {
		t.Errorf("the window holds %v queries per second, want 3", n)
	}
}

// TestTheStatsHoldTheRateUntilTheWindowIsFull checks that the rate and the
// window stand still while the window is not full.
//
// The events that come in between two samples do not move the rate: the
// callers that read the statistics in a loop see the same numbers.
func TestTheStatsHoldTheRateUntilTheWindowIsFull(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	first := st.Stats()

	// A write and a query inside the window.
	writeOne(t, st)
	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	second := st.Stats()
	if second.WriteRate != first.WriteRate {
		t.Errorf("the write rate moved from %v to %v", first.WriteRate, second.WriteRate)
	}
	if second.ReadRate != first.ReadRate {
		t.Errorf("the read rate moved from %v to %v", first.ReadRate, second.ReadRate)
	}
	if second.Interval != first.Interval {
		t.Errorf("the window moved from %v to %v", first.Interval, second.Interval)
	}
}

// TestTheStatsHoldTheSlowStatements checks that the snapshot counts the
// statements that are slow and leaves the fast ones alone.
func TestTheStatsHoldTheSlowStatements(t *testing.T) {
	st, _ := newTestStore(t, WithSlowLog(time.Millisecond, io.Discard))
	createTableWithThePool(t, st)
	ctx := context.Background()

	// A query that is fast enough.
	before := st.Stats().Slow
	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
	if after := st.Stats().Slow; after.Count != before.Count {
		t.Errorf("the log counted %d fast statements, want none", after.Count-before.Count)
	}

	// A query that takes longer than the threshold.
	rows, err = st.Query(ctx, slowQuery)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	got := st.Stats().Slow
	if got.Count < 1 {
		t.Errorf("the log counted %d slow statements, want at least one", got.Count)
	}
	if got.Max <= 0 {
		t.Errorf("the slowest statement took %v, want a time", got.Max)
	}
	if got.Dropped != 0 {
		t.Errorf("the log dropped %d statements, want none", got.Dropped)
	}
}

// TestTheStatsHoldNoSlowStatementWithoutTheLog checks that a store without
// the log of the slow statements reports no slow statement.
func TestTheStatsHoldNoSlowStatementWithoutTheLog(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, slowQuery)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	if got := st.Stats().Slow; got != (SlowStats{}) {
		t.Errorf("the snapshot holds the slow statements %+v, want none", got)
	}
}

// TestTheStatsHoldTheDriver checks that the snapshot holds the state of the
// driver of the primary database.
//
// The fields that the driver moves on its own are left out: the driver runs
// a checkpoint, a reclaim and a periodic scan in the background, and they
// report the time of their last run.
func TestTheStatsHoldTheDriver(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	if _, err := st.Driver().Scan(ctx); err != nil {
		t.Fatalf("Scan: %v", err)
	}

	got := st.Stats().Driver
	want := st.Driver().Stats()

	if got.Generation != want.Generation {
		t.Errorf("the generation is %v, want %v", got.Generation, want.Generation)
	}
	if got.CaptureCursor != want.CaptureCursor {
		t.Errorf("the capture cursor is %v, want %v", got.CaptureCursor, want.CaptureCursor)
	}
	if got.AckPosition != want.AckPosition {
		t.Errorf("the acknowledged position is %v, want %v", got.AckPosition, want.AckPosition)
	}
	if got.WALFrames != want.WALFrames {
		t.Errorf("the log holds %d frames, want %d", got.WALFrames, want.WALFrames)
	}
	if got.WALBytes != want.WALBytes {
		t.Errorf("the log holds %d bytes, want %d", got.WALBytes, want.WALBytes)
	}
	if got.Notifications != want.Notifications {
		t.Errorf("the driver delivered %d notifications, want %d", got.Notifications, want.Notifications)
	}
}

// TestTheStatsCountTheFailedQueries checks that a query that failed counts
// as a query of the business.
func TestTheStatsCountTheFailedQueries(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	if _, err := st.Query(ctx, "SELECT * FROM t WHERE"); err == nil {
		t.Fatal("the query did not fail")
	}

	if got := st.Stats().Reads; got != 1 {
		t.Errorf("the snapshot holds %d queries, want 1", got)
	}
}

// TestTheStatsCountTheFailedWrites checks that a write transaction that
// failed counts as a write transaction.
//
// The writer tells the failed actions apart from the ones that were
// written.
func TestTheStatsCountTheFailedWrites(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(id, v) VALUES(1, 'x')")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}

	// The second write breaks the unique constraint of the first one.
	ticket, err = st.Write(ctx, func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(id, v) VALUES(1, 'y')")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err == nil {
		t.Fatal("the action did not fail")
	}

	got := st.Stats()
	if got.Writes != 2 {
		t.Errorf("the snapshot holds %d write transactions, want 2", got.Writes)
	}
	if got.Batch.FailedOps != 1 {
		t.Errorf("the writer failed %d actions, want 1", got.Batch.FailedOps)
	}
}

// TestTheStatsAreTheSameForManyCallers checks that the callers that read
// the statistics at the same time see the same rate and the same window.
func TestTheStatsAreTheSameForManyCallers(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)

	first := st.Stats()

	const callers = 8
	snapshots := make(chan Stats, callers)
	for range callers {
		go func() {
			snapshots <- st.Stats()
		}()
	}
	for range callers {
		got := <-snapshots
		if got.WriteRate != first.WriteRate {
			t.Errorf("the write rate is %v, want %v", got.WriteRate, first.WriteRate)
		}
		if got.ReadRate != first.ReadRate {
			t.Errorf("the read rate is %v, want %v", got.ReadRate, first.ReadRate)
		}
		if got.Interval != first.Interval {
			t.Errorf("the window is %v, want %v", got.Interval, first.Interval)
		}
	}
}

// TestTheStatsHoldTheUptime checks that the snapshot holds the time the
// store has been open.
func TestTheStatsHoldTheUptime(t *testing.T) {
	st, _ := newTestStore(t)

	first := st.Stats()
	time.Sleep(20 * time.Millisecond)
	second := st.Stats()

	if first.Uptime < 0 {
		t.Errorf("the uptime is %v, want no negative time", first.Uptime)
	}
	if second.Uptime <= first.Uptime {
		t.Errorf("the uptime is %v, want more than %v", second.Uptime, first.Uptime)
	}
}

// TestTheStatsHoldTheCountersOfAClosedStore checks that the counters of a
// store that is closed are the ones the store had when it closed.
func TestTheStatsHoldTheCountersOfAClosedStore(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	writeOne(t, st)

	if err := st.Close(); err != nil {
		t.Fatalf("close the store: %v", err)
	}

	got := st.Stats()
	if got.Writes != 1 {
		t.Errorf("the snapshot holds %d write transactions, want 1", got.Writes)
	}
}
