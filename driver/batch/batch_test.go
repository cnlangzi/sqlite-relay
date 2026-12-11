package batch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/cnlangzi/sqlite-relay/driver"
)

// newTestWriter starts a writer on a fresh database.
func newTestWriter(t *testing.T, cfg Config) (*Writer, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	w, err := New(db, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w, db
}

// newTestDriver opens a driver on a fresh database.
func newTestDriver(t *testing.T) *driver.Driver {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	// The scan interval is long: the periodic checkpoint of the driver holds
	// a read transaction open, and a quiesce waits for it.
	d, err := driver.Open(context.Background(), driver.Config{
		DSN:          path + "?_journal_mode=WAL",
		ScanInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	if _, err := d.DB().Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return d
}

// scanAll collects the transactions the driver captured until it runs empty.
func scanAll(t *testing.T, d *driver.Driver) []driver.Change {
	t.Helper()
	var out []driver.Change
	for {
		batch, err := d.Scan(context.Background())
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(batch.Changes) == 0 {
			return out
		}
		out = append(out, batch.Changes...)
	}
}

// countRows counts the rows of the table.
func countRows(t *testing.T, db *sql.DB, where string) int {
	t.Helper()
	var n int
	query := "SELECT count(*) FROM t"
	if where != "" {
		query += " WHERE " + where
	}
	if err := db.QueryRow(query).Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	return n
}

// insert writes a row of the table.
func insert(tx *sql.Tx, v string) error {
	_, err := tx.Exec("INSERT INTO t(v) VALUES(?)", v)
	return err
}

// TestTheDefaultConfiguration checks the values the writer runs with when
// the caller leaves the configuration empty.
func TestTheDefaultConfiguration(t *testing.T) {
	w, _ := newTestWriter(t, Config{})
	if w.cfg.MaxBatch != 128 {
		t.Errorf("the writer batches %d operations, want 128", w.cfg.MaxBatch)
	}
	if w.cfg.Linger != time.Millisecond {
		t.Errorf("the writer waits %v for a batch, want 1ms", w.cfg.Linger)
	}
	if w.cfg.MaxDuration != 50*time.Millisecond {
		t.Errorf("the writer runs a batch for %v at most, want 50ms", w.cfg.MaxDuration)
	}
	if w.cfg.QueueSize != 1024 {
		t.Errorf("the queue holds %d operations, want 1024", w.cfg.QueueSize)
	}
}

// TestTheWriterUsesTheConnectionsOfTheDatabase checks that the transaction
// of a batch comes from the pool the caller gave to the writer.
func TestTheWriterUsesTheConnectionsOfTheDatabase(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 10 * time.Millisecond})
	ctx := context.Background()

	ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		if db.Stats().InUse == 0 {
			return errors.New("the transaction does not come from the pool of the caller")
		}
		return nil
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the operation failed: %v", err)
	}
}

// TestTheOperationsOfABatchAreCommitted checks that the operations of a
// batch end up in the database together.
func TestTheOperationsOfABatchAreCommitted(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	tickets := make([]*Ticket, 0, 2)
	for _, v := range []string{"a", "b"} {
		ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
			return insert(tx, v)
		}})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for _, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the operation failed: %v", err)
		}
	}
	if n := countRows(t, db, ""); n != 2 {
		t.Errorf("the database holds %d rows, want 2", n)
	}
}

// TestTheOperationsOfABatchRunInOrder checks that an operation sees the
// writes of the operations before it.
func TestTheOperationsOfABatchRunInOrder(t *testing.T) {
	w, _ := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	tickets := make([]*Ticket, 0, 3)
	for i := range 3 {
		want := i
		ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
			var n int
			if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
				return err
			}
			if n != want {
				return fmt.Errorf("the operation sees %d rows, want %d", n, want)
			}
			return insert(tx, "x")
		}})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for i, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the operation %d failed: %v", i, err)
		}
	}
}

// TestAFailingOperationDoesNotTakeTheBatchDown checks that an operation that
// fails keeps its own error and leaves the writes of the other operations
// alone.
func TestAFailingOperationDoesNotTakeTheBatchDown(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()
	failure := errors.New("the operation failed")

	failing, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		return failure
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	working, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		return insert(tx, "good")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	if err := failing.Await(ctx); !errors.Is(err, failure) {
		t.Errorf("the failing operation reports %v, want %v", err, failure)
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working operation failed: %v", err)
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the failed operation left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'good'"); n != 1 {
		t.Errorf("the working operation left %d rows behind, want 1", n)
	}
}

// TestAPanickingOperationDoesNotTakeTheBatchDown checks that an operation
// that panics is caught and does not take the batch down with it.
func TestAPanickingOperationDoesNotTakeTheBatchDown(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	panicking, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		panic("boom")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	working, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		return insert(tx, "good")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	if err := panicking.Await(ctx); err == nil {
		t.Error("the panicking operation reports no error")
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working operation failed: %v", err)
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the panicking operation left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'good'"); n != 1 {
		t.Errorf("the working operation left %d rows behind, want 1", n)
	}
}

// TestAFailedBatchFailsEveryOperation checks that an operation that ends the
// transaction takes the whole batch down and that the operations that did not
// run are marked as not executed.
func TestAFailedBatchFailsEveryOperation(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	ending, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		if err := insert(tx, "a"); err != nil {
			return err
		}
		return tx.Rollback()
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	never, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		return insert(tx, "b")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	failure := ending.Await(ctx)
	if failure == nil {
		t.Fatal("the batch did not fail")
	}
	if !errors.Is(failure, sql.ErrTxDone) {
		t.Errorf("the batch reports %v, want %v", failure, sql.ErrTxDone)
	}
	other := never.Await(ctx)
	if !errors.Is(other, failure) {
		t.Errorf("the operation reports %v, want the failure of the batch", other)
	}
	if !errors.Is(other, ErrNotExecuted) {
		t.Errorf("the operation reports %v, want %v", other, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the failed batch left %d rows behind, want 0", n)
	}
}

// TestAnOperationWhoseContextIsDoneIsSkipped checks that an operation whose
// context is done before it runs does not run at all.
func TestAnOperationWhoseContextIsDoneIsSkipped(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()
	skippedCtx, cancel := context.WithCancel(ctx)

	started := make(chan struct{})
	release := make(chan struct{})
	blocking, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		return nil
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	skipped, err := w.Submit(skippedCtx, Op{Run: func(tx *sql.Tx) error {
		return insert(tx, "a")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// The writer is busy with the first operation, the context of the second
	// one is done before it runs.
	<-started
	cancel()
	close(release)

	if err := blocking.Await(ctx); err != nil {
		t.Errorf("the blocking operation failed: %v", err)
	}
	if err := skipped.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the skipped operation reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the skipped operation left %d rows behind, want 0", n)
	}
}

// TestTheTicketKeepsItsResultWhenTheContextIsDone checks that the context
// of Await bounds the wait and nothing else.
func TestTheTicketKeepsItsResultWhenTheContextIsDone(t *testing.T) {
	w, _ := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		return nil
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-started

	waitCtx, cancel := context.WithCancel(ctx)
	waited := make(chan error, 1)
	go func() {
		waited <- ticket.Await(waitCtx)
	}()
	cancel()
	if err := <-waited; !errors.Is(err, context.Canceled) {
		t.Errorf("the wait reports %v, want %v", err, context.Canceled)
	}

	// The result of the operation is still there.
	close(release)
	if err := ticket.Await(ctx); err != nil {
		t.Errorf("the operation reports %v, want no error", err)
	}
}

// TestTheBatchIsSentWhenItIsFull checks that a batch that holds MaxBatch
// operations does not wait for the linger.
func TestTheBatchIsSentWhenItIsFull(t *testing.T) {
	w, _ := newTestWriter(t, Config{MaxBatch: 4, Linger: 10 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tickets := make([]*Ticket, 0, 4)
	for range 4 {
		ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error { return nil }})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for _, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the batch was not sent: %v", err)
		}
	}
}

// TestTheBatchIsSentWhenTheLingerIsOver checks that a batch that does not
// fill up waits for the linger.
func TestTheBatchIsSentWhenTheLingerIsOver(t *testing.T) {
	w, _ := newTestWriter(t, Config{Linger: 100 * time.Millisecond})
	ctx := context.Background()

	start := time.Now()
	ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error { return nil }})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the operation failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Errorf("the batch waited %v, want at least 100ms", elapsed)
	}
}

// TestTheBatchIsSentWhenTheTimeIsUp checks that a batch that takes too long
// is committed at the boundary of an operation.
func TestTheBatchIsSentWhenTheTimeIsUp(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 10 * time.Millisecond, MaxDuration: 100 * time.Millisecond})
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	slow, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		return insert(tx, "a")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	later, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		return insert(tx, "b")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}

	// The batch takes more time than it is allowed to.
	<-started
	time.Sleep(200 * time.Millisecond)
	close(release)

	if err := slow.Await(ctx); err != nil {
		t.Errorf("the slow operation failed: %v", err)
	}
	if err := later.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the late operation reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, "v = 'a'"); n != 1 {
		t.Errorf("the slow operation left %d rows behind, want 1", n)
	}
	if n := countRows(t, db, "v = 'b'"); n != 0 {
		t.Errorf("the late operation left %d rows behind, want 0", n)
	}
}

// TestTheSubmitWaitsWhenTheQueueIsFull checks that a submit waits for room
// in the queue instead of failing right away.
func TestTheSubmitWaitsWhenTheQueueIsFull(t *testing.T) {
	w, _ := newTestWriter(t, Config{MaxBatch: 1, QueueSize: 2, Linger: time.Second})
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	blocking, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		return nil
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-started

	// The queue holds two operations, the writer is busy with the first one.
	for range 2 {
		if _, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error { return nil }}); err != nil {
			t.Fatalf("submit: %v", err)
		}
	}

	waitCtx, cancel := context.WithCancel(ctx)
	waited := make(chan error, 1)
	go func() {
		_, err := w.Submit(waitCtx, Op{Run: func(tx *sql.Tx) error { return nil }})
		waited <- err
	}()
	select {
	case err := <-waited:
		t.Fatalf("the submit did not wait for room in the queue: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	if err := <-waited; !errors.Is(err, context.Canceled) {
		t.Errorf("the submit reports %v, want %v", err, context.Canceled)
	}
	close(release)
	if err := blocking.Await(ctx); err != nil {
		t.Errorf("the blocking operation failed: %v", err)
	}
}

// TestTheCloseDrainsTheQueue checks that the operations that were submitted
// before the close run and that a submit after the close fails.
func TestTheCloseDrainsTheQueue(t *testing.T) {
	w, db := newTestWriter(t, Config{Linger: 10 * time.Millisecond})
	ctx := context.Background()

	const ops = 16
	tickets := make([]*Ticket, 0, ops)
	for range ops {
		ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
			return insert(tx, "x")
		}})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for i, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the operation %d failed: %v", i, err)
		}
	}
	if n := countRows(t, db, ""); n != ops {
		t.Errorf("the database holds %d rows, want %d", n, ops)
	}
	if _, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error { return nil }}); !errors.Is(err, ErrClosed) {
		t.Errorf("the submit after the close reports %v, want %v", err, ErrClosed)
	}
}

// TestAnOperationWithoutARunFunctionIsRejected checks that an operation
// without a Run function does not enter the queue.
func TestAnOperationWithoutARunFunctionIsRejected(t *testing.T) {
	w, _ := newTestWriter(t, Config{})
	if _, err := w.Submit(context.Background(), Op{}); err == nil {
		t.Error("the operation without a Run function was accepted")
	}
}

// TestTheCountersOfTheWriter checks the counters of the writer after a batch
// with a failing operation.
func TestTheCountersOfTheWriter(t *testing.T) {
	w, _ := newTestWriter(t, Config{Linger: 50 * time.Millisecond})
	ctx := context.Background()

	failing, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		return errors.New("the operation failed")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	working, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error { return nil }})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if err := failing.Await(ctx); err == nil {
		t.Error("the failing operation reports no error")
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working operation failed: %v", err)
	}

	stats := w.Stats()
	if stats.Batches != 1 {
		t.Errorf("the writer ran %d batches, want 1", stats.Batches)
	}
	if stats.Ops != 2 {
		t.Errorf("the writer ran %d operations, want 2", stats.Ops)
	}
	if stats.FailedOps != 1 {
		t.Errorf("the writer counted %d failed operations, want 1", stats.FailedOps)
	}
	if stats.SkippedOps != 0 {
		t.Errorf("the writer counted %d skipped operations, want 0", stats.SkippedOps)
	}
	if stats.QueueLen != 0 {
		t.Errorf("the queue holds %d operations, want 0", stats.QueueLen)
	}
}

// TestTheDriverSeesOneTransactionPerBatch checks that a batch is one
// transaction in the write-ahead log.
func TestTheDriverSeesOneTransactionPerBatch(t *testing.T) {
	d := newTestDriver(t)
	w, err := New(d.DB(), Config{Linger: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	const ops = 8
	tickets := make([]*Ticket, 0, ops)
	for range ops {
		ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
			return insert(tx, "x")
		}})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for _, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the operation failed: %v", err)
		}
	}

	// The table and the batch are two transactions.
	changes := scanAll(t, d)
	if len(changes) != 2 {
		t.Errorf("the driver captured %d transactions, want 2", len(changes))
	}
}

// TestTheQuiesceWaitsForTheBatchInFlight checks that the quiesce of the
// driver waits for a batch that is in flight.
func TestTheQuiesceWaitsForTheBatchInFlight(t *testing.T) {
	d := newTestDriver(t)
	w, err := New(d.DB(), Config{Linger: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		return nil
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-started

	quiesced := make(chan error, 1)
	go func() {
		quiesced <- d.Quiesce(ctx)
	}()
	select {
	case err := <-quiesced:
		t.Fatalf("the quiesce did not wait for the batch: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	if err := <-quiesced; err != nil {
		t.Errorf("the quiesce failed: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Errorf("the operation failed: %v", err)
	}
}

// TestTheQuiesceThatBlocksReadsDoesNotStopTheBatch checks that a quiesce
// that holds the reads back does not stop a batch that is in flight.
//
// The operation of the batch reads through the transaction it is given, the
// read belongs to the transaction that was opened before the quiesce.
func TestTheQuiesceThatBlocksReadsDoesNotStopTheBatch(t *testing.T) {
	d := newTestDriver(t)
	w, err := New(d.DB(), Config{Linger: 10 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Submit(ctx, Op{Run: func(tx *sql.Tx) error {
		close(started)
		<-release
		var n int
		if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
			return err
		}
		return insert(tx, "x")
	}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	<-started

	quiesced := make(chan error, 1)
	go func() {
		quiesced <- d.QuiesceWith(ctx, driver.QuiesceOptions{BlockReads: true})
	}()
	time.Sleep(100 * time.Millisecond)
	close(release)

	if err := <-quiesced; err != nil {
		t.Errorf("the quiesce failed: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Errorf("the operation failed: %v", err)
	}
}
