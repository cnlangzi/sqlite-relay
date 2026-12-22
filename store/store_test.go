package store

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
)

// newTestStore opens a store on a fresh database.
func newTestStore(t *testing.T, opts ...Option) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	opts = append([]Option{
		WithDSN(path + "?_journal_mode=WAL"),
		WithReadDSN(path),
		WithBatch(batch.WithMaxLinger(10 * time.Millisecond)),
	}, opts...)
	st, err := Open(context.Background(), opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st, path
}

// createTable creates the table the tests write to.
func createTable(t *testing.T, st *Store) {
	t.Helper()
	ticket, err := st.Write(context.Background(), func(tx *batch.Tx) error {
		_, err := tx.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
}

// TestTheStoreHandsOutTheDriver checks that the store opens the driver and
// that the pools have the size the options ask for.
func TestTheStoreHandsOutTheDriver(t *testing.T) {
	st, _ := newTestStore(t)
	if st.Driver() == nil {
		t.Fatal("the store has no driver")
	}
	if got := st.write.Stats().MaxOpenConnections; got != 1 {
		t.Errorf("the write pool holds %d connections, want 1", got)
	}
	want := max(10, 2*runtime.NumCPU())
	if got := st.read.Stats().MaxOpenConnections; got != want {
		t.Errorf("the read pool holds %d connections, want %d", got, want)
	}
}

// TestTheReadPoolIsUnbounded checks that a read pool without a bound opens
// as many connections as it needs.
func TestTheReadPoolIsUnbounded(t *testing.T) {
	st, _ := newTestStore(t, WithMaxOpenReadConns(0))
	if got := st.read.Stats().MaxOpenConnections; got != 0 {
		t.Errorf("the read pool holds %d connections, want no bound", got)
	}
}

// TestTheStoreReadsWhileTheWriterRuns checks that the reads of the business
// run next to the writes.
//
// The read pool is a pool of its own: the reads do not wait for the write
// lock of SQLite.
func TestTheStoreReadsWhileTheWriterRuns(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)
	ctx := context.Background()

	// A write transaction that is in flight.
	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		close(started)
		<-release
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	<-started

	const readers = 8
	done := make(chan error, readers)
	for range readers {
		go func() {
			rows, err := st.Query(ctx, "SELECT count(*) FROM t")
			if err != nil {
				done <- err
				return
			}
			defer rows.Close()
			if !rows.Next() {
				done <- rows.Err()
				return
			}
			var n int
			if err := rows.Scan(&n); err != nil {
				done <- err
				return
			}
			done <- nil
		}()
	}
	for range readers {
		if err := <-done; err != nil {
			t.Fatalf("the read failed: %v", err)
		}
	}

	close(release)
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
}

// TestTheReadPoolWritesNothing checks that a write on a read connection is
// refused.
//
// The read pool opens the database read only.
func TestTheReadPoolWritesNothing(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)

	_, err := st.read.Exec("INSERT INTO t(v) VALUES('nope')")
	if err == nil {
		t.Fatal("the read pool wrote to the database")
	}
}

// TestTheQuiesceHoldsTheReadsBack checks that a quiesce holds the new reads
// back and that the resume lets them continue.
func TestTheQuiesceHoldsTheReadsBack(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)
	ctx := context.Background()

	if err := st.Quiesce(ctx); err != nil {
		t.Fatalf("Quiesce: %v", err)
	}
	defer st.Resume()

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
	case <-time.After(200 * time.Millisecond):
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
}

// TestTheQuiesceWaitsForTheRows checks that a quiesce returns only after the
// rows that are in flight are closed.
//
// The rows hold a read mark on the log: the reclaim of the driver waits for
// them.
func TestTheQuiesceWaitsForTheRows(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}

	quiesced := make(chan error, 1)
	go func() {
		quiesced <- st.Quiesce(ctx)
	}()
	select {
	case err := <-quiesced:
		t.Fatalf("the quiesce did not wait for the rows: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatalf("the quiesce failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the quiesce did not return after the rows were closed")
	}
}

// TestTheQuiesceFollowsTheContext checks that a quiesce that cannot drain
// the work in flight returns the error of the context and that the gate
// stays closed.
func TestTheQuiesceFollowsTheContext(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := st.Quiesce(short); err == nil {
		t.Fatal("the quiesce returned without an error")
	}
	defer st.Resume()

	// The gate stays closed: the new statements are still held back.
	done := make(chan error, 1)
	go func() {
		_, err := st.Query(ctx, "SELECT count(*) FROM t")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the read was not held back: %v", err)
	case <-time.After(200 * time.Millisecond):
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
}

// TestTheStoreNeedsAReadDSN checks that a store without a read DSN does not
// open.
func TestTheStoreNeedsAReadDSN(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	_, err := Open(context.Background(), WithDSN(path+"?_journal_mode=WAL"))
	if err == nil {
		t.Fatal("the store opened without a read DSN")
	}
}

// TestTheReadPoolCannotCheckpoint checks that a read connection cannot write
// the log back.
//
// The driver is the only one that may checkpoint the primary database: a
// checkpoint of the reader would write frames back that the consumer has not
// acknowledged.
func TestTheReadPoolCannotCheckpoint(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)

	var busy, log, ckpt int
	err := st.read.QueryRow("PRAGMA main.wal_checkpoint(PASSIVE)").Scan(&busy, &log, &ckpt)
	if err == nil {
		t.Fatal("the read pool checkpointed the database")
	}
}

// TestTheDriverTrustsTheReads checks that the driver keeps capturing while
// the read pool of the business is at work.
//
// The read connections hold a read mark on the log: they must not disturb the
// capture of the driver.
func TestTheDriverTrustsTheReads(t *testing.T) {
	st, _ := newTestStore(t)
	createTable(t, st)
	ctx := context.Background()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()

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
	if _, err := st.Driver().Scan(ctx); err != nil {
		t.Fatalf("Scan: %v", err)
	}
}

// ackStore captures the increments of the store and acknowledges them until
// stop is closed.
func ackStore(st *Store, stop <-chan struct{}) {
	d := st.Driver()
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
			_ = d.CaptureAck(context.Background(), batch.To)
		} else {
			time.Sleep(time.Millisecond)
		}
	}
}

const checkpointBytes = 4 << 20

// TestTheWALRestartsWhileTheWriterKeepsGoing checks that the log of a
// writer whose consumer acknowledges at once starts over while the writer
// keeps going.
//
// The driver writes the frames the consumer acknowledged back into the
// database file: the next write begins a new generation of the log and the
// log does not grow without bound.
//
// The size of the log is not the measure: it grows with the progress of the
// writer while the consumer catches up, and the speed of the machine decides
// how far the writer gets in that time.
func TestTheWALRestartsWhileTheWriterKeepsGoing(t *testing.T) {
	st, _ := newTestStore(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(64<<20),
		WithBatch(batch.WithMaxLinger(0)),
	)
	createTable(t, st)
	ctx := context.Background()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ackStore(st, stop)
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'x'
	}
	value := string(payload)

	var peak int64
	var frames int
	var restarted bool
	var written int64
	target := int64(10 * checkpointBytes)
	for written < target {
		ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
			_, err := tx.Exec("INSERT INTO t(v) VALUES(?)", value)
			return err
		})
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
		}
		written += int64(len(payload))
		stats := st.Stats().Driver
		if stats.WALFrames < frames {
			// The log started over: the driver wrote the frames back and
			// the write that followed began a new generation of it.
			restarted = true
		}
		frames = stats.WALFrames
		if live := stats.WALLiveBytes; live > peak {
			peak = live
		}
	}
	if !restarted {
		t.Errorf("the log never started over while the writer kept going, it grew to %d bytes", peak)
	}
	if at := st.Stats().Driver.Reclaim.At; !at.IsZero() {
		t.Errorf("the driver reclaimed the WAL at %v, want no reclaim", at)
	}
}

// TestTheWritePathCheckpointStaysBehindTheAck checks that the write path
// checkpoint of a writer whose consumer stopped acknowledging does not write
// the frames the consumer did not acknowledge back into the database.
//
// The wait of the checkpoint for the acknowledgement is measured in the
// driver package: the write path of the store holds the fsync of the commit
// as well, and the file system decides how long that takes.
func TestTheWritePathCheckpointStaysBehindTheAck(t *testing.T) {
	st, _ := newTestStore(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
		WithBatch(batch.WithMaxLinger(0)),
	)
	createTable(t, st)
	ctx := context.Background()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ackStore(st, stop)
	}()

	write := func(v string) {
		ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
			_, err := tx.Exec("INSERT INTO t(v) VALUES(?)", v)
			return err
		})
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
		}
	}

	for i := range 8 {
		write(fmt.Sprintf("warm-%d", i))
	}

	// The consumer has to acknowledge before it stops: the invariants below
	// compare the frames the driver wrote back with the frames the consumer
	// acknowledged.
	deadline := time.Now().Add(5 * time.Second)
	for st.Stats().Driver.AckPosition.Frame == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the consumer did not acknowledge the writes")
		}
		time.Sleep(time.Millisecond)
	}

	close(stop)
	wg.Wait()
	ack := st.Stats().Driver.AckPosition

	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'y'
	}
	value := string(payload)

	// The invariants of the write path: the frames the driver wrote back
	// never pass the frames the consumer acknowledged, and the
	// acknowledgement does not move once the consumer stopped.
	checkInvariants := func() error {
		stt := st.Stats().Driver
		if stt.BackfillFrames >= 0 &&
			stt.AckPosition.Salt1 == stt.CaptureCursor.Salt1 &&
			stt.AckPosition.Salt2 == stt.CaptureCursor.Salt2 &&
			uint64(stt.BackfillFrames) > stt.AckPosition.Frame {
			return fmt.Errorf("the backfill %d is ahead of the acknowledged frame %d", stt.BackfillFrames, stt.AckPosition.Frame)
		}
		if stt.AckPosition.Salt1 == ack.Salt1 && stt.AckPosition.Salt2 == ack.Salt2 &&
			stt.AckPosition.Frame != ack.Frame {
			return fmt.Errorf("the acknowledgement moved after the consumer stopped")
		}
		return nil
	}

	// The log has to grow past the threshold of the write path checkpoint,
	// otherwise the checkpoint does not run at all and the invariants hold
	// for nothing.
	deadline = time.Now().Add(5 * time.Second)
	for st.Stats().Driver.WALLiveBytes < checkpointBytes {
		if time.Now().After(deadline) {
			t.Fatal("the live WAL did not reach the checkpoint threshold")
		}
		write(value)
	}

	// The write path checkpoint of the write that crossed the threshold runs
	// on the writer goroutine, after the ticket of that write settled. A
	// write whose action waits holds the writer: the checkpoint has run
	// when the action starts, and the log did not start over yet.
	started := make(chan struct{})
	release := make(chan struct{})
	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		close(started)
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	<-started
	violation := checkInvariants()
	close(release)
	if err := ticket.Await(ctx); err != nil {
		t.Fatalf("the action failed: %v", err)
	}
	if violation != nil {
		t.Fatalf("%v", violation)
	}

	for range 20 {
		write(value)
		if err := checkInvariants(); err != nil {
			t.Fatalf("%v", err)
		}
	}
}

// TestTheWritePathDoesNotWaitOnEveryCommitWhenTheAckIsBehind checks that a
// consumer whose acknowledgement stays behind does not add the checkpoint
// wait to every later write.
func TestTheWritePathDoesNotWaitOnEveryCommitWhenTheAckIsBehind(t *testing.T) {
	st, _ := newTestStore(t,
		WithScanInterval(10*time.Millisecond),
		WithReclaimBytes(1<<30),
		WithReclaimInterval(time.Hour),
		WithBatch(batch.WithMaxLinger(0)),
	)
	createTable(t, st)
	ctx := context.Background()

	payload := make([]byte, 8<<10)
	for i := range payload {
		payload[i] = 'y'
	}
	value := string(payload)

	write := func() time.Duration {
		start := time.Now()
		ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
			_, err := tx.Exec("INSERT INTO t(v) VALUES(?)", value)
			return err
		})
		if err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			t.Fatalf("the action failed: %v", err)
		}
		return time.Since(start)
	}

	deadline := time.Now().Add(5 * time.Second)
	for st.Stats().Driver.WALLiveBytes < checkpointBytes {
		if time.Now().After(deadline) {
			t.Fatal("the live WAL did not reach the checkpoint threshold")
		}
		write()
	}

	// The first commit that meets the threshold waits for the
	// acknowledgement. Later commits skip that wait.
	_ = write()
	start := time.Now()
	const n = 20
	for range n {
		write()
	}
	elapsed := time.Since(start)
	if elapsed >= time.Duration(n)*5*time.Millisecond {
		t.Errorf("%d writes took %v, want the checkpoint wait skipped", n, elapsed)
	}
	stt := st.Stats().Driver
	if stt.BackfillFrames >= 0 &&
		stt.AckPosition.Frame > 0 &&
		uint64(stt.BackfillFrames) > stt.AckPosition.Frame {
		t.Fatalf("nBackfill %d is ahead of the acknowledged frame %d", stt.BackfillFrames, stt.AckPosition.Frame)
	}
}
