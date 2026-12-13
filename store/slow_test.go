package store

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// logWriter is the writer of the slow log of a test.
//
// It keeps the lines it got and it can hold the write that comes first back,
// so that the queue of the log fills up.
type logWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
	// block reports whether the first write waits for the release.
	block bool
	// release is closed when the blocked write may go on.
	release chan struct{}
	// releaseOnce closes the release channel once.
	releaseOnce sync.Once
	// blockOnce blocks the first write until the release comes.
	blockOnce sync.Once
}

// newLogWriter returns a writer that writes the lines as they come.
func newLogWriter() *logWriter {
	return &logWriter{release: make(chan struct{})}
}

// newBlockingLogWriter returns a writer that holds its first write back
// until it is unblocked.
func newBlockingLogWriter() *logWriter {
	w := newLogWriter()
	w.block = true
	return w
}

// Write implements io.Writer.
func (w *logWriter) Write(p []byte) (int, error) {
	if w.block {
		w.blockOnce.Do(func() { <-w.release })
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// unblock lets the writes go.
func (w *logWriter) unblock() {
	w.releaseOnce.Do(func() { close(w.release) })
}

// text returns the lines the writer got.
func (w *logWriter) text() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// lines returns the lines the writer got.
func (w *logWriter) lines() []string {
	text := w.text()
	if text == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(text, "\n"), "\n")
}

// waitForLine waits until a line that holds the text shows up.
func (w *logWriter) waitForLine(t *testing.T, text string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, line := range w.lines() {
			if strings.Contains(line, text) {
				return line
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the log holds no line with %q, it holds %q", text, w.lines())
	return ""
}

// TestTheStoreHasNoSlowLogWithoutTheOption checks that a store that nobody
// asked a slow log of holds no queue and no goroutine of a log.
func TestTheStoreHasNoSlowLogWithoutTheOption(t *testing.T) {
	st, _ := newTestStore(t)
	if st.slow != nil {
		t.Fatal("the store has a slow log")
	}

	// The statements of the business run as they did before the option
	// existed.
	createTable(t, st)
	ctx := context.Background()
	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
}

// TestTheSlowLogUsesTheDefaults checks that a threshold that is not greater
// than zero is the default one and that a writer that is nil is the standard
// error.
func TestTheSlowLogUsesTheDefaults(t *testing.T) {
	st, _ := newTestStore(t, WithSlowLog(0, nil))
	if st.slow.threshold != defaultSlowThreshold {
		t.Errorf("the threshold is %v, want %v", st.slow.threshold, defaultSlowThreshold)
	}
	if st.slow.writer != os.Stderr {
		t.Errorf("the writer is %v, want the standard error", st.slow.writer)
	}
}

// TestTheSlowLogHoldsTheStatementsOfTheBusiness checks that the log tells
// which pool a statement ran on and what it did.
func TestTheSlowLogHoldsTheStatementsOfTheBusiness(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	createTable(t, st)
	ctx := context.Background()

	// The write of the business runs in the transaction of its batch.
	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}

	// The read of the business runs on the read pool.
	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !rows.Next() {
		t.Fatalf("the query returned no row: %v", rows.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	write := w.waitForLine(t, `sql="INSERT INTO t(v) VALUES('x')"`)
	if !strings.Contains(write, "pool=write kind=exec") {
		t.Errorf("the line of the write holds %q", write)
	}
	read := w.waitForLine(t, `sql="SELECT count(*) FROM t"`)
	if !strings.Contains(read, "pool=read kind=query") {
		t.Errorf("the line of the read holds %q", read)
	}
	commit := w.waitForLine(t, `sql="COMMIT"`)
	if !strings.Contains(commit, "pool=write kind=commit") {
		t.Errorf("the line of the commit holds %q", commit)
	}
}

// TestTheSlowLogHoldsTheFailedStatements checks that the log tells the
// statement that failed from the ones that succeeded.
func TestTheSlowLogHoldsTheFailedStatements(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	createTable(t, st)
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

	line := w.waitForLine(t, "error=")
	if !strings.Contains(line, "UNIQUE constraint failed") {
		t.Errorf("the line of the failure holds %q", line)
	}
}

// TestTheSlowLogHoldsNothingUnderTheThreshold checks that a statement that
// is fast enough does not reach the log.
func TestTheSlowLogHoldsNothingUnderTheThreshold(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Hour, w))
	createTable(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	if lines := w.lines(); len(lines) != 0 {
		t.Errorf("the log holds %d lines: %q", len(lines), lines)
	}
}

// TestTheSlowLogIgnoresTheWaitOfTheGate checks that the wait of the gate is
// not part of the time of a statement.
//
// Every statement of a quiesced business would be slow otherwise.
func TestTheSlowLogIgnoresTheWaitOfTheGate(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(200*time.Millisecond, w))
	createTable(t, st)
	ctx := context.Background()

	if err := st.Quiesce(ctx); err != nil {
		t.Fatalf("Quiesce: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		rows, err := st.Query(ctx, "SELECT count(*) FROM t")
		if err == nil {
			err = rows.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the read was not held back: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	st.Resume()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the read failed after the resume: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read did not continue after the resume")
	}

	time.Sleep(100 * time.Millisecond)
	if lines := w.lines(); len(lines) != 0 {
		t.Errorf("the log holds %d lines: %q", len(lines), lines)
	}
}

// TestTheSlowLogDoesNotHoldTheBusiness checks that the business runs when
// the writer of the log is blocked.
//
// The events that the queue cannot hold are dropped and counted.
func TestTheSlowLogDoesNotHoldTheBusiness(t *testing.T) {
	w := newBlockingLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	// The writer lets the log go before the store closes: the close waits
	// for the goroutine of the log.
	t.Cleanup(w.unblock)
	createTable(t, st)
	ctx := context.Background()

	stmt, err := st.write.PrepareContext(ctx, "SELECT 1")
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()

	done := make(chan error, 1)
	go func() {
		for range slowQueueSize + 500 {
			if _, err := stmt.ExecContext(ctx); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the statement failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the statements did not finish")
	}

	if got := st.slow.dropped.Load(); got == 0 {
		t.Fatal("the log dropped no event")
	}
}

// TestTheSlowLogTellsTheDroppedEvents checks that the log tells how many
// events it dropped.
func TestTheSlowLogTellsTheDroppedEvents(t *testing.T) {
	w := newBlockingLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	t.Cleanup(w.unblock)
	createTable(t, st)
	ctx := context.Background()

	stmt, err := st.write.PrepareContext(ctx, "SELECT 1")
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()

	for range slowQueueSize + 500 {
		if _, err := stmt.ExecContext(ctx); err != nil {
			t.Fatalf("the statement failed: %v", err)
		}
	}
	dropped := st.slow.dropped.Load()
	if dropped == 0 {
		t.Fatal("the log dropped no event")
	}

	w.unblock()
	w.waitForLine(t, fmt.Sprintf("dropped %d events", dropped))
}

// TestTheSlowLogHoldsOneLinePerStatement checks that a statement with a
// newline in it stays on one line and that a long statement is truncated.
func TestTheSlowLogHoldsOneLinePerStatement(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	createTable(t, st)
	ctx := context.Background()

	long := "INSERT INTO t(v) VALUES('" + strings.Repeat("x", 2000) + "')"
	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		if _, err := tx.Exec("INSERT INTO t(v) VALUES('a\nb')"); err != nil {
			return err
		}
		_, err := tx.Exec(long)
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}

	// The newline of the statement is quoted: the statement stays on one
	// line.
	line := w.waitForLine(t, `VALUES('a\nb')`)
	if !strings.Contains(line, `sql="INSERT INTO t(v) VALUES('a\nb')"`) {
		t.Errorf("the line of the statement holds %q", line)
	}

	// The long statement is truncated.
	truncated := w.waitForLine(t, "sql="+strconv.Quote(long[:slowSQLLimit]+"..."))
	if !strings.Contains(truncated, "sqlite-relay: slow statement: pool=write kind=exec duration=") {
		t.Errorf("the line of the long statement holds %q", truncated)
	}
	if strings.Contains(w.text(), long) {
		t.Error("the log holds the whole statement")
	}
	for _, line := range w.lines() {
		if !strings.Contains(line, "sqlite-relay: slow statement:") {
			t.Errorf("the log holds a line that is not a statement: %q", line)
		}
	}
}

// TestTheSlowLogWritesTheEventsBeforeTheCloseReturns checks that the events
// of the business are written before the close of the store returns.
//
// The events that come after the close are dropped.
func TestTheSlowLogWritesTheEventsBeforeTheCloseReturns(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	createTable(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("close the store: %v", err)
	}
	if !strings.Contains(w.text(), `sql="SELECT count(*) FROM t"`) {
		t.Errorf("the log holds no line of the query: %q", w.text())
	}

	lines := len(w.lines())
	st.slow.observe(conn.SlowEvent{Kind: "exec", SQL: "SELECT 1", Duration: time.Second})
	if got := len(w.lines()); got != lines {
		t.Errorf("the log holds %d lines, want %d", got, lines)
	}
}

// TestTheSlowLogHoldsNoStatementOfTheDriver checks that the control
// connections of the driver are not watched.
//
// They are not the statements of the business.
func TestTheSlowLogHoldsNoStatementOfTheDriver(t *testing.T) {
	w := newLogWriter()
	st, _ := newTestStore(t, WithSlowLog(time.Nanosecond, w))
	createTable(t, st)
	ctx := context.Background()

	if _, err := st.Driver().Checkpoint(ctx); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	for _, line := range w.lines() {
		if strings.Contains(line, "wal_checkpoint") {
			t.Errorf("the log holds a statement of the driver: %q", line)
		}
	}
}
