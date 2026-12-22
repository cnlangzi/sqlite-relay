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
	"github.com/cnlangzi/sqlite-relay/internal/conn"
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

// newTestWriterWithDeferredKey starts a writer on a fresh database whose
// foreign keys are checked when the transaction commits.
//
// The commit of a batch that breaks a foreign key fails, which is the way
// to reach the path of a failed commit.
func newTestWriterWithDeferredKey(t *testing.T) (*Writer, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_foreign_keys=on")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE parent(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec("CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	w, err := New(db, WithMaxLinger(50*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w, db
}

// newTestDriver opens a driver on a fresh database.
//
// The driver does not own the business connections: the test opens the pool
// of them with the connector of the driver. The gate of the business is the
// one the driver quiesces through.
func newTestDriver(t *testing.T) (*driver.Driver, *sql.DB, conn.Quiescer) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	// The scan interval is long: the periodic work of the driver does not
	// interfere with the batches of the test.
	gate := conn.NewGate()
	d, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(time.Hour),
		driver.WithQuiescer(gate),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	db := sql.OpenDB(d.Connector())
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return d, db, gate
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
	if w.cfg.maxLinger != 0 {
		t.Errorf("the writer waits %v for a batch, want none", w.cfg.maxLinger)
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
	if w.cfg.maxLinger != 0 {
		t.Errorf("the writer waits %v for a batch, want none", w.cfg.maxLinger)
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

// TestAFailingActionLeavesTheRestOfTheBatch checks that an action that
// fails rolls back to its savepoint: the writes of the other actions land,
// the action that failed keeps its own error and the later action runs.
func TestAFailingActionLeavesTheRestOfTheBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()
	failure := errors.New("the action failed")

	first, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "first")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	second, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "second")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	failing, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		return failure
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	later, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "later")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	err = failing.Await(ctx)
	if !errors.Is(err, failure) {
		t.Errorf("the failing action reports %v, want %v", err, failure)
	}
	if errors.Is(err, ErrBatchFailed) {
		t.Errorf("the failing action reports %v, it is the error of the action", err)
	}
	for i, ticket := range []*Ticket{first, second, later} {
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the action %d failed: %v", i, err)
		}
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the failing action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, ""); n != 3 {
		t.Errorf("the database holds %d rows, want 3", n)
	}
}

// TestAPanickingActionLeavesTheRestOfTheBatch checks that an action that
// panics is caught, rolls back to its savepoint and leaves the other
// actions of the batch, and that the writer goes on with the next batch.
func TestAPanickingActionLeavesTheRestOfTheBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	working, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "good")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	panicking, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "bad"); err != nil {
			return err
		}
		panic("boom")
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
	if n := countRows(t, db, "v = 'good'"); n != 1 {
		t.Errorf("the working action left %d rows behind, want 1", n)
	}
	if n := countRows(t, db, "v = 'bad'"); n != 0 {
		t.Errorf("the panicking action left %d rows behind, want 0", n)
	}

	next, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "next")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := next.Await(ctx); err != nil {
		t.Errorf("the action of the next batch failed: %v", err)
	}
	if n := countRows(t, db, "v = 'next'"); n != 1 {
		t.Errorf("the next batch left %d rows behind, want 1", n)
	}
}

// TestAnActionThatEndsTheTransactionFailsAlone checks that an action that
// tries to end the transaction of its batch fails, and that the other
// actions of the batch continue.
func TestAnActionThatEndsTheTransactionFailsAlone(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	ending, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "a"); err != nil {
			return err
		}
		_, err := tx.Exec("COMMIT")
		return err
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

	if err := ending.Await(ctx); err == nil {
		t.Fatal("the action that ended the transaction reports no error")
	}
	if err := later.Await(ctx); err != nil {
		t.Errorf("the later action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'a'"); n != 0 {
		t.Errorf("the refused action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'b'"); n != 1 {
		t.Errorf("the later action left %d rows behind, want 1", n)
	}
}

// TestAnActionThatCommitsWithAStatementOfItsOwnVoidsTheBatch checks that an
// action cannot commit the transaction of its batch with a statement that
// holds more than one statement.
func TestAnActionThatCommitsWithAStatementOfItsOwnVoidsTheBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	ending, err := w.Exec(ctx, func(tx *Tx) error {
		// The statement holds a commit of its own.
		_, err := tx.Exec("INSERT INTO t(v) VALUES('a'); COMMIT")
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

	if err := ending.Await(ctx); err == nil {
		t.Fatal("the action that ended the transaction reports no error")
	}
	if err := never.Await(ctx); err != nil {
		t.Errorf("the later action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'b'"); n != 1 {
		t.Errorf("the later action left %d rows behind, want 1", n)
	}
}

// TestAFailedCommitFailsEveryAction checks that a batch whose commit fails
// rolls back: every action of it gets an error and no write of the batch
// lands in the database.
func TestAFailedCommitFailsEveryAction(t *testing.T) {
	w, db := newTestWriterWithDeferredKey(t)
	ctx := context.Background()

	first, err := w.Exec(ctx, func(tx *Tx) error {
		// The foreign key is checked when the transaction commits.
		_, err := tx.Exec("INSERT INTO child(pid) VALUES(42)")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	second, err := w.Exec(ctx, func(tx *Tx) error {
		_, err := tx.Exec("INSERT INTO child(pid) VALUES(42)")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	for i, ticket := range []*Ticket{first, second} {
		err := ticket.Await(ctx)
		if err == nil {
			t.Errorf("the action %d reports no error", i)
			continue
		}
		if errors.Is(err, ErrNotExecuted) {
			t.Errorf("the action %d reports %v, it ran", i, err)
		}
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM child").Scan(&n); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if n != 0 {
		t.Errorf("the failed commit left %d rows behind, want 0", n)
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

// TestASkippedActionKeepsTheReasonWhyItDidNotRun checks that an action that
// was skipped keeps the reason why it did not run, even when the batch it
// belongs to fails.
func TestASkippedActionKeepsTheReasonWhyItDidNotRun(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(100*time.Millisecond))
	ctx := context.Background()
	skippedCtx, cancel := context.WithCancel(ctx)

	skipped, err := w.Exec(skippedCtx, func(tx *Tx) error {
		return insert(tx, "skipped")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	failing, err := w.Exec(ctx, func(tx *Tx) error {
		return errors.New("the action failed")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	// The writer collects the batch: the context of the first action is
	// done before it runs, the second action fails.
	cancel()

	if err := failing.Await(ctx); err == nil {
		t.Error("the failing action reports no error")
	}
	err = skipped.Await(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("the skipped action reports %v, want %v", err, context.Canceled)
	}
	if !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the skipped action reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the skipped action left %d rows behind, want 0", n)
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

// TestTheExecEntersTheQueueWhileTheBatchRuns checks that the writer takes
// the actions of the next batch while it runs the current one.
func TestTheExecEntersTheQueueWhileTheBatchRuns(t *testing.T) {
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

	done := make(chan *Ticket, 1)
	go func() {
		ticket, err := w.Exec(ctx, func(tx *Tx) error { return nil })
		if err != nil {
			t.Errorf("exec: %v", err)
		}
		done <- ticket
	}()
	select {
	case ticket := <-done:
		if ticket == nil {
			t.Fatal("the exec returned no ticket")
		}
		close(release)
		if err := blocking.Await(ctx); err != nil {
			t.Errorf("the blocking action failed: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			t.Errorf("the queued action failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("the exec waited for the commit of the batch")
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
	deadline := time.Now().Add(2 * time.Second)
	for w.Stats().QueueLen < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("the queue holds %d actions, want 3", w.Stats().QueueLen)
		}
		time.Sleep(time.Millisecond)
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

	queued, err := w.Exec(ctx, func(tx *Tx) error { return insert(tx, "queued") })
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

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
	if err := queued.Await(ctx); err != nil {
		t.Errorf("the queued action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'x'"); n != 0 {
		t.Errorf("the cancelled action left %d rows behind, want 0", n)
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

// TestTheCountersOfTheWriter checks the counters of the writer after a
// batch with a failing action.
func TestTheCountersOfTheWriter(t *testing.T) {
	w, _ := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	working, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "x")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	failing, err := w.Exec(ctx, func(tx *Tx) error {
		return errors.New("the action failed")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	later, err := w.Exec(ctx, func(tx *Tx) error { return nil })
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := failing.Await(ctx); err == nil {
		t.Error("the failing action reports no error")
	}
	if err := working.Await(ctx); err != nil {
		t.Errorf("the working action failed: %v", err)
	}
	if err := later.Await(ctx); err != nil {
		t.Errorf("the later action failed: %v", err)
	}

	stats := w.Stats()
	if stats.Batches != 1 {
		t.Errorf("the writer ran %d batches, want 1", stats.Batches)
	}
	if stats.Ops != 3 {
		t.Errorf("the writer ran %d actions, want 3", stats.Ops)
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
	d, db, _ := newTestDriver(t)
	w, err := New(db, WithMaxLinger(50*time.Millisecond))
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
	_, db, gate := newTestDriver(t)
	w, err := New(db, WithMaxLinger(10*time.Millisecond))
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
		quiesced <- gate.Quiesce(ctx)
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

// TestTheQuiesceDoesNotStopTheReadOfTheBatch checks that a quiesce does not
// stop a read of a batch that is in flight.
//
// The action of the batch reads through the transaction it is given, the
// read belongs to the transaction that was opened before the quiesce.
func TestTheQuiesceDoesNotStopTheReadOfTheBatch(t *testing.T) {
	_, db, gate := newTestDriver(t)
	w, err := New(db, WithMaxLinger(10*time.Millisecond))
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
		quiesced <- gate.Quiesce(ctx)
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

// TestTheLatencyObserverHoldsTheLatenciesOfTheActions checks that the
// observer is told how long the actions that ran took.
//
// The actions that were skipped are not told: they never touched the
// database.
func TestTheLatencyObserverHoldsTheLatenciesOfTheActions(t *testing.T) {
	var mu sync.Mutex
	var latencies []time.Duration
	w, _ := newTestWriter(t, WithLatencyObserver(func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		latencies = append(latencies, d)
	}))

	// An action that ran.
	ticket, err := w.Exec(context.Background(), func(tx *Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		t.Fatalf("the action failed: %v", err)
	}

	// An action whose caller gave up before it ran.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	skipped, err := w.Exec(ctx, func(tx *Tx) error {
		t.Error("the action ran")
		return nil
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if err := skipped.Await(context.Background()); !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("the action failed with %v, want %v", err, ErrNotExecuted)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(latencies) != 1 {
		t.Fatalf("the observer was told %d latencies, want one", len(latencies))
	}
	if latencies[0] <= 0 {
		t.Errorf("the action took %v, want a time", latencies[0])
	}
}

// TestTheTicketIsSettledBeforeTheAfterCommitCallback checks that the caller
// of an action does not wait for the callback that runs after the commit.
//
// The store writes the frames of the log back in the callback: the caller of
// the write does not wait for the checkpoint.
func TestTheTicketIsSettledBeforeTheAfterCommitCallback(t *testing.T) {
	release := make(chan struct{})
	running := make(chan struct{})
	var once sync.Once
	w, _ := newTestWriter(t, WithAfterCommit(func(context.Context) {
		once.Do(func() { close(running) })
		<-release
	}))
	defer func() {
		close(release)
		w.Close()
	}()

	ticket, err := w.Exec(context.Background(), func(tx *Tx) error {
		return insert(tx, "x")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	// The callback runs and waits for the test.
	select {
	case <-running:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback did not run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action did not settle while the callback ran: %v", err)
	}
}

// TestTheLatencyOfAnActionDoesNotHoldTheAfterCommitCallback checks that the
// latency of an action does not cover the callback that runs after the
// commit.
//
// The store writes the frames of the log back in the callback: the latency
// of the write is the wait of the queue, the statements and the commit.
func TestTheLatencyOfAnActionDoesNotHoldTheAfterCommitCallback(t *testing.T) {
	const hold = 100 * time.Millisecond
	var mu sync.Mutex
	var latency time.Duration
	w, _ := newTestWriter(t,
		WithLatencyObserver(func(d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			latency = d
		}),
		WithAfterCommit(func(context.Context) {
			time.Sleep(hold)
		}),
	)

	ticket, err := w.Exec(context.Background(), func(tx *Tx) error {
		return insert(tx, "x")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if latency >= hold {
		t.Errorf("the latency of the action was %v, want less than the %v the callback held", latency, hold)
	}
}

// TestASerialWriterHasNoLingerFloor checks that a single caller that waits
// for each write is not held back by a linger.
func TestASerialWriterHasNoLingerFloor(t *testing.T) {
	w, _ := newTestWriter(t)
	ctx := context.Background()
	start := time.Now()
	for range 100 {
		ticket, err := w.Exec(ctx, func(tx *Tx) error {
			return insert(tx, "x")
		})
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Errorf("100 serial writes took %v, want less than 1s", elapsed)
	}
}

// TestAUniqueConflictLeavesTheOtherActions checks that a UNIQUE conflict of
// one action does not roll back the other actions of the batch.
func TestAUniqueConflictLeavesTheOtherActions(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	first, err := w.Exec(ctx, func(tx *Tx) error {
		_, err := tx.Exec("INSERT INTO t(id, v) VALUES(1, 'first')")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	conflict, err := w.Exec(ctx, func(tx *Tx) error {
		_, err := tx.Exec("INSERT INTO t(id, v) VALUES(1, 'conflict')")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	third, err := w.Exec(ctx, func(tx *Tx) error {
		_, err := tx.Exec("INSERT INTO t(id, v) VALUES(2, 'third')")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	if err := first.Await(ctx); err != nil {
		t.Errorf("the first action failed: %v", err)
	}
	err = conflict.Await(ctx)
	if err == nil {
		t.Fatal("the conflicting action reports no error")
	}
	if errors.Is(err, ErrBatchFailed) {
		t.Errorf("the conflicting action reports %v, want the UNIQUE error", err)
	}
	if err := third.Await(ctx); err != nil {
		t.Errorf("the third action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'first'"); n != 1 {
		t.Errorf("the first action left %d rows behind, want 1", n)
	}
	if n := countRows(t, db, "v = 'conflict'"); n != 0 {
		t.Errorf("the conflicting action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'third'"); n != 1 {
		t.Errorf("the third action left %d rows behind, want 1", n)
	}
}

// TestAPanicLeavesTheOtherActions checks that a panic of one action does
// not roll back the other actions of the batch.
func TestAPanicLeavesTheOtherActions(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	first, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "first")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	panicking, err := w.Exec(ctx, func(tx *Tx) error {
		if err := insert(tx, "panic"); err != nil {
			return err
		}
		panic("boom")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	third, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "third")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	if err := first.Await(ctx); err != nil {
		t.Errorf("the first action failed: %v", err)
	}
	if err := panicking.Await(ctx); err == nil {
		t.Fatal("the panicking action reports no error")
	} else if errors.Is(err, ErrBatchFailed) {
		t.Errorf("the panicking action reports %v, want the panic", err)
	}
	if err := third.Await(ctx); err != nil {
		t.Errorf("the third action failed: %v", err)
	}
	if n := countRows(t, db, "v = 'first'"); n != 1 {
		t.Errorf("the first action left %d rows behind, want 1", n)
	}
	if n := countRows(t, db, "v = 'panic'"); n != 0 {
		t.Errorf("the panicking action left %d rows behind, want 0", n)
	}
	if n := countRows(t, db, "v = 'third'"); n != 1 {
		t.Errorf("the third action left %d rows behind, want 1", n)
	}
}

// TestARollbackOfTheWholeTransactionFailsTheBatch checks that an error that
// rolls the whole transaction back takes the writes of the batch with it
// and that the writer goes on with the next batch.
func TestARollbackOfTheWholeTransactionFailsTheBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(50*time.Millisecond))
	ctx := context.Background()

	if _, err := db.Exec("INSERT INTO t(id, v) VALUES(1, 'seed')"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	first, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "first")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	rolling, err := w.Exec(ctx, func(tx *Tx) error {
		_, err := tx.Exec("INSERT OR ROLLBACK INTO t(id, v) VALUES(1, 'conflict')")
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	third, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "third")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	if err := first.Await(ctx); !errors.Is(err, ErrBatchFailed) {
		t.Errorf("the first action reports %v, want %v", err, ErrBatchFailed)
	}
	if err := rolling.Await(ctx); err == nil {
		t.Fatal("the rolling action reports no error")
	}
	if err := third.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the third action reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, "v != 'seed'"); n != 0 {
		t.Errorf("the rolled back batch left %d rows behind, want 0", n)
	}

	next, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "next")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := next.Await(ctx); err != nil {
		t.Errorf("the action of the next batch failed: %v", err)
	}
}

// TestACancelledActionThatRollsTheTransactionBackFailsTheBatch checks that
// cancelling the context of an action in the middle of a statement rolls
// the whole transaction back.
func TestACancelledActionThatRollsTheTransactionBackFailsTheBatch(t *testing.T) {
	w, db := newTestWriter(t, WithMaxLinger(80*time.Millisecond), WithMaxTxDuration(5*time.Second))
	ctx := context.Background()

	if _, err := db.Exec("CREATE TABLE big(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := range 2000 {
		if _, err := tx.Exec("INSERT INTO big(v) VALUES(?)", fmt.Sprintf("row-%d", i)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	first, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "first")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	started := make(chan struct{})
	rolling, err := w.Exec(cancelCtx, func(tx *Tx) error {
		close(started)
		_, err := tx.Exec(`UPDATE big SET v = (
			WITH RECURSIVE c(x) AS (
				SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000000
			) SELECT count(*) FROM c
		)`)
		return err
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	third, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "third")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}

	<-started
	time.Sleep(5 * time.Millisecond)
	cancel()

	if err := first.Await(ctx); !errors.Is(err, ErrBatchFailed) {
		t.Errorf("the first action reports %v, want %v", err, ErrBatchFailed)
	}
	if err := rolling.Await(ctx); err == nil {
		t.Fatal("the cancelled action reports no error")
	}
	if err := third.Await(ctx); !errors.Is(err, ErrNotExecuted) {
		t.Errorf("the third action reports %v, want %v", err, ErrNotExecuted)
	}
	if n := countRows(t, db, ""); n != 0 {
		t.Errorf("the rolled back batch left %d rows behind, want 0", n)
	}

	next, err := w.Exec(ctx, func(tx *Tx) error {
		return insert(tx, "next")
	})
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if err := next.Await(ctx); err != nil {
		t.Errorf("the action of the next batch failed: %v", err)
	}
}
