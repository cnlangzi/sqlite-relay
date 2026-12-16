package store

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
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

// slowWrite hands a write transaction to the writer that takes a while and
// waits for it.
func slowWrite(t *testing.T, st *Store, d time.Duration) {
	t.Helper()
	ticket, err := st.Write(context.Background(), func(tx *batch.Tx) error {
		time.Sleep(d)
		_, err := tx.Exec("INSERT INTO t(v) VALUES('y')")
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

	if got.Transactions != 0 {
		t.Errorf("the snapshot holds %d write transactions, want none", got.Transactions)
	}
	if got.Ops != 0 {
		t.Errorf("the snapshot holds %d write operations, want none", got.Ops)
	}
	if got.Reads != 0 {
		t.Errorf("the snapshot holds %d queries, want none", got.Reads)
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

// TestTheStatsCountTheTransactionsTheOperationsAndTheReads checks that the
// snapshot counts the write transactions, the write operations and the
// queries of the business.
func TestTheStatsCountTheTransactionsTheOperationsAndTheReads(t *testing.T) {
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
	if got.Transactions != 3 {
		t.Errorf("the snapshot holds %d write transactions, want 3", got.Transactions)
	}
	if got.Batch.Batches != 3 {
		t.Errorf("the writer dispatched %d batches, want 3", got.Batch.Batches)
	}
	if got.Ops != 3 {
		t.Errorf("the snapshot holds %d write operations, want 3", got.Ops)
	}
	if got.Batch.Ops != 3 {
		t.Errorf("the writer ran %d actions, want 3", got.Batch.Ops)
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
	if got.Transactions != 2 {
		t.Errorf("the snapshot holds %d write transactions, want 2", got.Transactions)
	}
	if got.Ops != 2 {
		t.Errorf("the snapshot holds %d write operations, want 2", got.Ops)
	}
	if got.Batch.FailedOps != 1 {
		t.Errorf("the writer failed %d actions, want 1", got.Batch.FailedOps)
	}
}

// TestTheStatsHoldTheSameCountersForManyCallers checks that the callers that
// read the statistics at the same time see the same counters.
func TestTheStatsHoldTheSameCountersForManyCallers(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	writeOne(t, st)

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
		if got.Transactions != first.Transactions {
			t.Errorf("the snapshot holds %d write transactions, want %d", got.Transactions, first.Transactions)
		}
		if got.Ops != first.Ops {
			t.Errorf("the snapshot holds %d write operations, want %d", got.Ops, first.Ops)
		}
		if got.Reads != first.Reads {
			t.Errorf("the snapshot holds %d queries, want %d", got.Reads, first.Reads)
		}
	}
}

// TestTheStatsHoldTheReadPool checks that the snapshot holds the statistics
// of the read pool.
//
// The pool holds the connection of a query while the query runs.
func TestTheStatsHoldTheReadPool(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}

	got := st.Stats().ReadPool
	if got.InUse == 0 {
		t.Errorf("the read pool holds no connection in use, want the one of the query")
	}
	if got.OpenConnections == 0 {
		t.Errorf("the read pool holds no connection, want the one of the query")
	}

	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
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
	if got.Transactions != 1 {
		t.Errorf("the snapshot holds %d write transactions, want 1", got.Transactions)
	}
	if got.Ops != 1 {
		t.Errorf("the snapshot holds %d write operations, want 1", got.Ops)
	}
}

// TestTheStoreKeepsTheObserverOfTheCaller checks that the store calls the
// observer of the latencies that the caller set.
//
// The store watches the latencies of the writes itself: the two observers
// are called.
func TestTheStoreKeepsTheObserverOfTheCaller(t *testing.T) {
	var mu sync.Mutex
	var latencies []time.Duration
	st, _ := newTestStore(t, WithBatch(batch.WithLatencyObserver(func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		latencies = append(latencies, d)
	})))
	createTableWithThePool(t, st)

	// The window starts here.
	st.Stats()
	writeOne(t, st)
	got := st.Stats()

	mu.Lock()
	defer mu.Unlock()
	if len(latencies) != 1 {
		t.Errorf("the observer of the caller was told %d latencies, want one", len(latencies))
	}
	if got.WriteLatency.Count != 1 {
		t.Errorf("the statistics hold %d write operations, want one", got.WriteLatency.Count)
	}
}
