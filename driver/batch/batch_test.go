package batch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/cnlangzi/sqlite-relay/driver"
)

// newTestWriter starts a writer on a fresh database.
func newTestWriter(t *testing.T, opts ...Option) (*Writer, *sql.DB) {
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
	w, err := New(db, opts...)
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
func insert(tx *Tx, v string) error {
	_, err := tx.Exec("INSERT INTO t(v) VALUES(?)", v)
	return err
}

// TestTheDefaultConfiguration checks the values the writer runs with when
// the caller sets no option.
func TestTheDefaultConfiguration(t *testing.T) {
	w, _ := newTestWriter(t)
	if w.cfg.maxBatchSize != 128 {
		t.Errorf("the writer batches %d actions, want 128", w.cfg.maxBatchSize)
	}
	if w.cfg.maxLinger != 500*time.Millisecond {
		t.Errorf("the writer waits %v for a batch, want 500ms", w.cfg.maxLinger)
	}
	if w.cfg.maxTxDuration != 500*time.Millisecond {
		t.Errorf("the writer runs a batch for %v at most, want 500ms", w.cfg.maxTxDuration)
	}
}

// TestAnOptionThatIsNotSetIsIgnored checks that a value that is not greater
// than zero is a value that was not set.
func TestAnOptionThatIsNotSetIsIgnored(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxBatchSize(0), WithMaxLinger(0), WithMaxTxDuration(-time.Second))
	if w.cfg.maxBatchSize != 128 {
		t.Errorf("the writer batches %d actions, want 128", w.cfg.maxBatchSize)
	}
	if w.cfg.maxLinger != 500*time.Millisecond {
		t.Errorf("the writer waits %v for a batch, want 500ms", w.cfg.maxLinger)
	}
	if w.cfg.maxTxDuration != 500*time.Millisecond {
		t.Errorf("the writer runs a batch for %v at most, want 500ms", w.cfg.maxTxDuration)
	}
}

// TestTheOptionsSetTheValuesOfTheWriter checks that the options of the
// caller are the values the writer runs with.
func TestTheOptionsSetTheValuesOfTheWriter(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxBatchSize(4), WithMaxLinger(time.Second), WithMaxTxDuration(2*time.Second))
	if w.cfg.maxBatchSize != 4 {
		t.Errorf("the writer batches %d actions, want 4", w.cfg.maxBatchSize)
	}
	if w.cfg.maxLinger != time.Second {
		t.Errorf("the writer waits %v for a batch, want 1s", w.cfg.maxLinger)
	}
	if w.cfg.maxTxDuration != 2*time.Second {
		t.Errorf("the writer runs a batch for %v at most, want 2s", w.cfg.maxTxDuration)
	}
}

// TestTheWriterUsesTheConnectionsOfTheDatabase checks that the transaction
// of a batch comes from the pool the caller gave to the writer.
func TestTheWriterUsesTheConnectionsOfTheDatabase(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(10*time.Millisecond))
	ctx := context.Background()

	ticket, err := w.Exec(ctx, func(tx *Tx) error {
		if db.Stats().InUse == 0 {
			return errors.New("the transaction does not come from the pool of the caller")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
}

// TestTheActionsOfABatchAreCommitted checks that the actions of a batch end
// up in the database together.
func TestTheActionsOfABatchAreCommitted(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	tickets := make([]*Ticket, 0, 2)
	for _, v := range []string{"a", "b"} {
		ticket, err := w.Exec(ctx, func(tx *Tx) error {
			return insert(tx, v)
		})
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for _, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
		}
	}
	if n := countRows(t, db, ""); n != 2 {
		t.Errorf("the database holds %d rows, want 2", n)
	}
}

// TestTheActionsOfABatchRunInOrder checks that an action sees the writes of
// the actions before it.
func TestTheActionsOfABatchRunInOrder(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	tickets := make([]*Ticket, 0, 3)
	for i := range 3 {
		want := i
		ticket, err := w.Exec(ctx, func(tx *Tx) error {
			var n int
			if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
				return err
			}
			if n != want {
				return fmt.Errorf("the action sees %d rows, want %d", n, want)
			}
			return insert(tx, "x")
		})
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for i, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the action %d failed: %v", i, err)
		}
	}
}

// TestAFailingActionDoesNotTakeTheBatchDown checks that an action that
// fails keeps its own error and leaves the writes of the other actions
// alone.
func TestAFailingActionDoesNotTakeTheBatchDown(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()
	failure := errors.New("the action failed")

	failing, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		return failure
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	working, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "good")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	if err := failing.Await(ctx); !errors.Is(err, failure) {
		t.Errorf("the failing action reports %v, want %v", err, failure)
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the failed action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'good'"); n != 1 {
		t.Errorf("the working action left %d rows behind, want 1", n)
	}
}

// TestAPanickingActionDoesNotTakeTheBatchDown checks that an action that
// panics is caught and does not take the batch down with it.
func TestAPanickingActionDoesNotTakeTheBatchDown(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	panicking, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		panic("boom")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	working, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "good")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	if err := panicking.Await(ctx); err == nil {
		t.Error("the panicking action reports no error")
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the panicking action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'good'"); n != 1 {
		t.Errorf("the working action left %d rows behind, want 1", n)
	}
}

// TestAFailedBatchFailsEveryAction checks that an action that ends the
// transaction takes the whole batch down and that the actions that did not
// run are marked as not executed.
func TestAFailedBatchFailsEveryAction(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	ending, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "a"); err != nil {
			return err
		}
		// The action ends the transaction with raw SQL, the writer owns
		// the transaction.
		_, err := tx.Exec("ROLLBACK")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	never, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "b")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	failure := ending.Await(ctx)
	if failure == nil {
		t.Fatal("the batch did not fail")
	}
	other := never.Await(ctx)
	if !errors.Is(other, failure) {
		t.Errorf("the action reports %v, want the failure of the batch", other)
	}
	if !errors.Is(other, ErrNotExecuted) {
		t.Errorf("the action reports %v, want %v", other, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the failed batch left %d rows behind, want 0", n)
	}
}

// TestAnActionWhoseContextIsDoneIsSkipped checks that an action whose
// context is done before it runs does not run at all.
func TestAnActionWhoseContextIsDoneIsSkipped(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(100*time.Millisecond))
	ctx := context.Background()
	skippedCtx, cancel := context.WithCancel(ctx)

	working, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "a")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	skipped, err := w.Exec(skippedCtx, func(tx *Tx) error {
		return insert(tx, "b")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	// The writer collects the batch: the context of the second action is
	// done before it runs.
	cancel()

	if err := working.Await(ctx); err != nil {
		t.Errorf("the working action failed: %v", err)
	}
	if err := skipped.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the skipped action reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 1 {
		t.Errorf("the database holds %d rows, want 1", n)
	}
}

// TestTheTicketKeepsItsResultWhenTheContextIsDone checks that the context
// of Await bounds the wait and nothing else.
func TestTheTicketKeepsItsResultWhenTheContextIsDone(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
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

	// The result of the action is still there.
	close(release)
	if err := ticket.Await(ctx); err != nil {
		t.Errorf("the action reports %v, want no error", err)
	}
}

// TestTheBatchIsSentWhenItIsFull checks that a batch that holds maxBatchSize
// actions does not wait for the linger.
func TestTheBatchIsSentWhenItIsFull(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxBatchSize(4), WithMaxLinger(10*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// The actions come in at the same time: the writer takes the batch as
	// soon as it is full.
	var wg sync.WaitGroup
	tickets := make([]*Ticket, 4)
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticket, err := w.Exec(ctx, func(tx *Tx) error { return nil })
			if err != nil {
				t.Errorf("exec: %v", err)
				return
			}
			tickets[i] = ticket
		}()
	}
	wg.Wait()

	for i, ticket := range tickets {
		if ticket == nil {
			continue
		}
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the action %d was not sent with the batch: %v", i, err)
		}
	}
}

// TestTheBatchIsSentWhenTheLingerIsOver checks that a batch that does not
// fill up waits for the linger.
func TestTheBatchIsSentWhenTheLingerIsOver(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxLinger(100*time.Millisecond))
	ctx := context.Background()

	start := time.Now()
	ticket, err := w.Exec(ctx, func(tx *Tx) error { return nil })
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Errorf("the batch waited %v, want at least 100ms", elapsed)
	}
}

// TestTheBatchIsSentWhenTheTimeIsUp checks that a batch that takes too long
// is committed at the boundary of an action.
func TestTheBatchIsSentWhenTheTimeIsUp(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(10*time.Millisecond), WithMaxTxDuration(100*time.Millisecond))
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	slow, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return insert(tx, "a")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	later, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "b")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	// The batch takes more time than it is allowed to.
	<-started
	time.Sleep(200 * time.Millisecond)
	close(release)

	if err := slow.Await(ctx); err != nil {
		t.Errorf("the slow action failed: %v", err)
	}
	if err := later.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the late action reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, "v = 'a'"); n != 1 {
		t.Errorf("the slow action left %d rows behind, want 1", n)
	}
	if n := countRows(t, db, "v = 'b'"); n != 0 {
		t.Errorf("the late action left %d rows behind, want 0", n)
	}
}

// TestTheExecWaitsWhileTheBatchRuns checks that the writer takes no new
// action while it runs a batch: the callers wait for the commit.
func TestTheExecWaitsWhileTheBatchRuns(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxBatchSize(1))
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	blocking, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	<-started

	// The writer runs the batch: it takes no new action.
	waited := make(chan error, 1)
	go func() {
		_, err := w.Exec(ctx, func(tx *Tx) error { return nil })
		waited <- err
	}()
	select {
	case err := <-waited:
		t.Fatalf("the exec did not wait for the commit: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if n := w.Stats().QueueLen; n != 0 {
		t.Errorf("the queue holds %d actions, want 0", n)
	}

	close(release)
	if err := blocking.Await(ctx); err != nil {
		t.Errorf("the blocking action failed: %v", err)
	}
	if err := <-waited; err != nil {
		t.Errorf("the exec failed: %v", err)
	}
}

// TestTheWaitingActionsFormTheNextBatch checks that the actions that wait
// for the writer run in the next batch.
func TestTheWaitingActionsFormTheNextBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxBatchSize(3), WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	blocking, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return insert(tx, "first")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	<-started

	type result struct {
		ticket *Ticket
		err    error
	}
	results := make(chan result, 3)
	for range 3 {
		go func() {
			ticket, err := w.Exec(ctx, func(tx *Tx) error {
				return insert(tx, "x")
			})
			results <- result{ticket: ticket, err: err}
		}()
	}
	// The writer runs the batch: the actions wait for the commit.
	time.Sleep(100 * time.Millisecond)
	select {
	case r := <-results:
		t.Fatalf("an action entered the queue while the writer ran the batch: %v", r.err)
	default:
	}
	if n := w.Stats().QueueLen; n != 0 {
		t.Errorf("the queue holds %d actions, want 0", n)
	}

	close(release)
	if err := blocking.Await(ctx); err != nil {
		t.Errorf("the blocking action failed: %v", err)
	}
	for i := range 3 {
		r := <-results
		if r.err != nil {
			t.Fatalf("exec: %v", r.err)
		}
		if err := r.ticket.Await(ctx); err != nil {
			t.Errorf("the action %d failed: %v", i, err)
		}
	}
	// The first batch and the batch of the waiting actions.
	if b := w.Stats().Batches; b != 2 {
		t.Errorf("the writer ran %d batches, want 2", b)
	}
	if n := countRows(t, db, ""); n != 4 {
		t.Errorf("the database holds %d rows, want 4", n)
	}
}

// TestTheExecGivesUpWhenTheContextIsDone checks that an exec that waits for
// the writer gives up when its context is done: the action never runs.
func TestTheExecGivesUpWhenTheContextIsDone(t *testing.T) {
	w, db := newTestWriter(t, WithMaxBatchSize(1))
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	blocking, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	<-started

	waitCtx, cancel := context.WithCancel(ctx)
	waited := make(chan error, 1)
	go func() {
		_, err := w.Exec(waitCtx, func(tx *Tx) error { return insert(tx, "x") })
		waited <- err
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-waited; !errors.Is(err, context.Canceled) {
		t.Errorf("the exec reports %v, want %v", err, context.Canceled)
	}

	close(release)
	if err := blocking.Await(ctx); err != nil {
		t.Errorf("the blocking action failed: %v", err)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the database holds %d rows, want 0", n)
	}
}

// TestTheCloseDrainsTheQueue checks that the actions that were submitted
// before the close run and that an exec after the close fails.
func TestTheCloseDrainsTheQueue(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(10*time.Millisecond))
	ctx := context.Background()

	const actions = 16
	tickets := make([]*Ticket, 0, actions)
	for range actions {
		ticket, err := w.Exec(ctx, func(tx *Tx) error {
			return insert(tx, "x")
		})
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for i, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the action %d failed: %v", i, err)
		}
	}
	if n := countRows(t, db, ""); n != actions {
		t.Errorf("the database holds %d rows, want %d", n, actions)
	}
	if _, err := w.Exec(ctx, func(tx *Tx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Errorf("the exec after the close reports %v, want %v", err, ErrClosed)
	}
}

// TestANilActionIsRejected checks that an action that is nil does not enter
// the queue.
func TestANilActionIsRejected(t *testing.T) {
	w, _ := newTestWriter(t)
	if _, err := w.Exec(context.Background(), nil); err == nil {
		t.Error("the action that is nil was accepted")
	}
	if n := w.Stats().QueueLen; n != 0 {
		t.Errorf("the queue holds %d actions, want 0", n)
	}
}

// TestTheCountersOfTheWriter checks the counters of the writer after a batch
// with a failing action.
func TestTheCountersOfTheWriter(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	failing, err := w.Exec(ctx, func(tx *Tx) error {
		return errors.New("the action failed")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	working, err := w.Exec(ctx, func(tx *Tx) error { return nil })
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := failing.Await(ctx); err == nil {
		t.Error("the failing action reports no error")
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working action failed: %v", err)
	}

	stats := w.Stats()
	if stats.Batches != 1 {
		t.Errorf("the writer ran %d batches, want 1", stats.Batches)
	}
	if stats.Ops != 2 {
		t.Errorf("the writer ran %d actions, want 2", stats.Ops)
	}
	if stats.FailedOps != 1 {
		t.Errorf("the writer counted %d failed actions, want 1", stats.FailedOps)
	}
	if stats.SkippedOps != 0 {
		t.Errorf("the writer counted %d skipped actions, want 0", stats.SkippedOps)
	}
	if stats.QueueLen != 0 {
		t.Errorf("the queue holds %d actions, want 0", stats.QueueLen)
	}
}

// TestTheDriverSeesOneTransactionPerBatch checks that a batch is one
// transaction in the write-ahead log.
func TestTheDriverSeesOneTransactionPerBatch(t *testing.T) {
	d := newTestDriver(t)
	w, err := New(d.DB(), WithMaxLinger(50*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	const actions = 8
	tickets := make([]*Ticket, 0, actions)
	for range actions {
		ticket, err := w.Exec(ctx, func(tx *Tx) error {
			return insert(tx, "x")
		})
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	for _, ticket := range tickets {
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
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
	w, err := New(d.DB(), WithMaxLinger(10*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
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
		t.Errorf("the action failed: %v", err)
	}
}

// TestTheQuiesceThatBlocksReadsDoesNotStopTheBatch checks that a quiesce
// that holds the reads back does not stop a batch that is in flight.
//
// The action of the batch reads through the transaction it is given, the
// read belongs to the transaction that was opened before the quiesce.
func TestTheQuiesceThatBlocksReadsDoesNotStopTheBatch(t *testing.T) {
	d := newTestDriver(t)
	w, err := New(d.DB(), WithMaxLinger(10*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := w.Exec(ctx, func(tx *Tx) error {
		close(started)
		<-release
		var n int
		if err := tx.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
			return err
		}
		return insert(tx, "x")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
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
		t.Errorf("the action failed: %v", err)
	}
}
