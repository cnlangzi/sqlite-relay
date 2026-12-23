package snapshot

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/segment"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// newTestDriver opens a driver on a fresh database.
func newTestDriver(t *testing.T) (*driver.Driver, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "primary.db")
	d, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return d, path
}

// newTestSpool opens a spool in a directory.
func newTestSpool(t *testing.T, root string) *spool.Spool {
	t.Helper()
	sp, err := spool.Open(context.Background(), spool.Config{
		Root:       root,
		DatabaseID: "app.db",
		Mode:       spool.ModeFull,
	})
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	t.Cleanup(func() { sp.Close() })
	return sp
}

// capture is the capture of the primary database of the tests.
//
// It stands in for the capture of the peer runtime: it scans the changes of
// the driver and appends them to the spool.
type capture struct {
	drv *driver.Driver
	sp  *spool.Spool

	mu     sync.Mutex
	cond   *sync.Cond
	active bool
	busy   bool
	// stopped ends the capture. The capture ends before the driver is
	// closed: a scan that runs while the driver closes its connections is
	// a race.
	stopped bool
	// done is closed when the capture goroutine ended.
	done chan struct{}
}

// newCapture starts a capture of the primary database.
//
// The capture ends when the test ends. The driver may not be closed while the
// capture scans it: the driver closes its connections and a scan that uses a
// connection that is being closed is a race.
func newCapture(t *testing.T, d *driver.Driver, sp *spool.Spool) *capture {
	t.Helper()
	c := &capture{drv: d, sp: sp, active: true, done: make(chan struct{})}
	c.cond = sync.NewCond(&c.mu)
	go c.loop()
	t.Cleanup(c.stop)
	return c
}

// stop ends the capture and waits for the goroutine that runs it.
func (c *capture) stop() {
	c.mu.Lock()
	c.stopped = true
	c.active = false
	c.cond.Broadcast()
	c.mu.Unlock()
	<-c.done
}

// loop scans the changes of the driver and appends them to the spool.
func (c *capture) loop() {
	defer close(c.done)
	for {
		c.mu.Lock()
		for !c.active && !c.stopped {
			c.cond.Wait()
		}
		if c.stopped {
			c.busy = false
			c.cond.Broadcast()
			c.mu.Unlock()
			return
		}
		c.busy = true
		c.mu.Unlock()

		batch, err := c.drv.Scan(context.Background())
		if err == nil {
			for _, change := range batch.Changes {
				tx := spool.Tx{
					Pos: spool.Pos{
						Salt1:     change.Pos.Salt1,
						Salt2:     change.Pos.Salt2,
						Frame:     change.Pos.Frame,
						WALOffset: change.Pos.WALOffset,
					},
					CommitPages: change.CommitPages,
				}
				for _, p := range change.Pages {
					tx.Pages = append(tx.Pages, spool.Page{Pgno: p.Pgno, Data: p.Data})
				}
				if err := c.sp.Append(context.Background(), tx); err != nil {
					return
				}
			}
			if len(batch.Changes) > 0 {
				// The segment is published, the stream holds the
				// transactions.
				if err := c.sp.Flush(context.Background()); err != nil {
					return
				}
			}
		}

		c.mu.Lock()
		c.busy = false
		c.cond.Broadcast()
		c.mu.Unlock()
		if err != nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Suspend stops the capture until the returned function is called.
func (c *capture) Suspend(ctx context.Context) (func(), error) {
	c.mu.Lock()
	c.active = false
	for c.busy {
		c.cond.Wait()
	}
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		c.active = true
		c.cond.Broadcast()
		c.mu.Unlock()
	}, nil
}

// idleCapture is a capture that does not capture anything.
//
// The stream of the spool stays empty, the snapshot is the baseline of the
// stream that follows it.
type idleCapture struct{}

// Suspend stops the capture.
func (c *idleCapture) Suspend(ctx context.Context) (func(), error) {
	return func() {}, nil
}

// insert writes a row into the primary database.
//
// The driver does not own the business connections: the test opens the pool
// of them with the connector of the driver.
func insert(t *testing.T, d *driver.Driver, v string) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", v); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

// createTable creates the table the tests write to.
func createTable(t *testing.T, d *driver.Driver) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
}

// rows returns the rows of the table of a database.
func rows(t *testing.T, path string) []string {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	r, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer r.Close()
	var out []string
	for r.Next() {
		var v string
		if err := r.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, v)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// theSnapshotFile returns the file of the snapshot in a directory.
func theSnapshotFile(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("the directory holds %d files, want the file of the snapshot", len(entries))
	}
	return filepath.Join(dir, entries[0].Name())
}

// waitFor waits until the condition holds or the timeout is over.
func waitFor(t *testing.T, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// TestTheSnapshotOfADatabaseWithoutAWriteAheadLog checks that the producer
// takes a snapshot when the write-ahead log of the primary database is gone.
//
// SQLite deletes the log when the last connection to the database closes.
// The stream of the spool holds the transactions that were captured before
// the close: the file of the database holds them as well and the snapshot is
// the baseline of the stream that follows them.
func TestTheSnapshotOfADatabaseWithoutAWriteAheadLog(t *testing.T) {
	d, path := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	// The stream holds the transaction of the insert.
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq >= 2
	}) {
		ack, _ := sp.Durable()
		t.Fatalf("the stream holds the sequence number %d, want at least 2", ack.Seq)
	}

	// The capture ends before the driver closes: a scan that runs while the
	// driver closes its connections is a race.
	cap.stop()

	// The primary database closes: SQLite deletes the log.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d2, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d2.Close()

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d2, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()
	if meta.BaselineSeq == 0 {
		t.Fatal("the snapshot has no baseline")
	}

	// The snapshot holds the state of the primary database.
	if got := rows(t, theSnapshotFile(t, dir)); len(got) != 1 || got[0] != "first" {
		t.Errorf("the snapshot holds %v, want the rows of the primary", got)
	}
}

func TestSnapshotIsBoundToTheLastTransactionOfTheStream(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The stream holds the transaction of the insert.
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq >= 2
	}) {
		ack, _ := sp.Durable()
		t.Fatalf("the stream holds the sequence number %d, want at least 2", ack.Seq)
	}

	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()
	if meta.BaselineSeq == 0 {
		t.Fatal("the snapshot has no baseline")
	}
	if meta.DatabaseID != segment.DatabaseID("app.db") {
		t.Error("the snapshot names another database")
	}
	if meta.PageSize == 0 {
		t.Error("the snapshot names no page size")
	}
	if meta.Bytes == 0 {
		t.Error("the snapshot is empty")
	}

	// The snapshot holds the state of the primary database.
	snapshot := theSnapshotFile(t, dir)
	if got := rows(t, snapshot); len(got) != 1 || got[0] != "first" {
		t.Errorf("the snapshot holds %v, want the rows of the primary", got)
	}

	// The stream continues after the baseline of the snapshot.
	insert(t, d, "second")
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq > meta.BaselineSeq
	}) {
		ack, _ := sp.Durable()
		t.Fatalf("the stream holds the sequence number %d, want more than the baseline %d", ack.Seq, meta.BaselineSeq)
	}
}

func TestSnapshotDrainsTheTransactionsOfTheBoundary(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	p, err := New(Config{Dir: t.TempDir(), DatabaseID: "app.db", StreamID: 1}, d, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq >= 2
	}) {
		t.Fatal("the stream did not hold the transactions")
	}

	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	r.Close()

	// The stream of the spool ends at the baseline of the snapshot: the
	// transactions that follow it are the ones the backup applies.
	refs, err := sp.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	var last uint64
	for _, ref := range refs {
		last = ref.SeqEnd
	}
	if last != meta.BaselineSeq {
		t.Errorf("the stream ends at the sequence number %d, want the baseline %d", last, meta.BaselineSeq)
	}
}

// TestTheSnapshotIsTakenAgainWhenTheStreamIsReset checks that the producer
// does not hand out a snapshot that belongs to a stream that is gone.
//
// The stream of the segments is reset while the snapshot is taken: the
// snapshot belongs to the stream that was reset and the producer takes it
// again.
func TestTheSnapshotIsTakenAgainWhenTheStreamIsReset(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	reset := &resetCapture{Capture: cap, sp: sp}
	p, err := New(Config{Dir: t.TempDir(), DatabaseID: "app.db", StreamID: 1}, d, sp, reset)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The stream holds the transaction of the insert.
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq >= 2
	}) {
		ack, _ := sp.Durable()
		t.Fatalf("the stream holds the sequence number %d, want at least 2", ack.Seq)
	}

	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()
	// The snapshot was taken again: the stream was reset while the first
	// attempt was taken.
	if got := reset.count(); got < 2 {
		t.Errorf("the capture was suspended %d times, want the snapshot to be taken again", got)
	}
	// The snapshot belongs to the stream that is there now.
	if meta.Epoch != sp.Epoch() {
		t.Errorf("the snapshot names the epoch %d, want the epoch %d of the stream", meta.Epoch, sp.Epoch())
	}
}

// resetCapture resets the stream of the segments the first time the capture
// is suspended.
type resetCapture struct {
	Capture
	sp *spool.Spool

	mu       sync.Mutex
	suspends int
	reset    bool
	// every resets the stream on every suspension and not only on the
	// first one.
	every bool
}

// Suspend stops the capture and resets the stream the first time.
func (c *resetCapture) Suspend(ctx context.Context) (func(), error) {
	c.mu.Lock()
	c.suspends++
	reset := !c.reset || c.every
	c.reset = true
	c.mu.Unlock()

	resume, err := c.Capture.Suspend(ctx)
	if err != nil {
		return nil, err
	}
	if reset {
		if err := c.sp.Reset(ctx, c.sp.Epoch()+1); err != nil {
			return nil, err
		}
	}
	return resume, nil
}

// count returns the number of the times the capture was suspended.
func (c *resetCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.suspends
}

// TestTheSnapshotOfADatabaseWhoseLogWasReset checks that the producer takes a
// snapshot when the write-ahead log of the primary database was reset after
// the stream ended.
//
// The stream of the spool ends in the generation of the log that is gone. The
// snapshot reads the transactions of the new generation and the stream covers
// the database again.
func TestTheSnapshotOfADatabaseWhoseLogWasReset(t *testing.T) {
	d, path := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	// The stream holds the transaction of the insert.
	if !waitFor(t, func() bool {
		ack, err := sp.Durable()
		return err == nil && ack.Seq >= 2
	}) {
		ack, _ := sp.Durable()
		t.Fatalf("the stream holds the sequence number %d, want at least 2", ack.Seq)
	}

	// The capture ends before the driver closes: a scan that runs while the
	// driver closes its connections is a race.
	cap.stop()

	// The primary database closes: SQLite deletes the log. The database is
	// opened again: the log of the new generation holds another transaction.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d2, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d2.Close()
	insert(t, d2, "second")

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d2, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()

	// The stream covers the database again: it ends at the baseline of the
	// snapshot.
	refs, err := sp.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	var last uint64
	for _, ref := range refs {
		last = ref.SeqEnd
	}
	if last != meta.BaselineSeq {
		t.Errorf("the stream ends at the sequence number %d, want the baseline %d", last, meta.BaselineSeq)
	}
	// The snapshot holds the state of the primary database.
	if got := rows(t, theSnapshotFile(t, dir)); len(got) != 2 || got[1] != "second" {
		t.Errorf("the snapshot holds %v, want the rows of the primary", got)
	}
}

func TestSnapshotOfADatabaseWithoutAStream(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	createTable(t, d)
	insert(t, d, "first")

	p, err := New(Config{Dir: t.TempDir(), DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The capture did not append anything yet, the stream is empty and the
	// snapshot is the baseline of the stream that follows it.
	meta, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()
	if meta.BaselineSeq != 0 {
		t.Errorf("the baseline of the snapshot is %d, want 0", meta.BaselineSeq)
	}
}

func TestTheFileOfTheSnapshotIsRemovedWhenItIsClosed(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("the directory holds %d files, want the file of the snapshot", len(entries))
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory: %v", err)
	}
	if len(entries) != 0 {
		t.Error("the file of the snapshot was not removed")
	}
}

// TestTheReadersOfTheStreamShareTheBaseline checks that the peers that ask
// for a baseline share the file of it.
//
// The stream of the spool holds one baseline: the file of it is written once
// and it is removed when the last reader of it is closed.
func TestTheReadersOfTheStreamShareTheBaseline(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	createTable(t, d)
	insert(t, d, "first")

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	first, r1, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	second, r2, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if first != second {
		t.Errorf("the second reader got the manifest %+v, want %+v", second, first)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Errorf("the directory holds %d files, want the file of the baseline", len(entries))
	}

	// The first reader is done: the file stays for the second one.
	if err := r1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Errorf("the directory holds %d files, want the file of the baseline", len(entries))
	}

	// The last reader is done: the file is gone.
	if err := r2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("the directory holds %d files, want none", len(entries))
	}
}

// TestTheSnapshotOfAMissingFileIsAnError checks that the producer reports
// the file of a baseline that is gone instead of failing.
//
// The file of the baseline may be removed while the stream holds it: the
// producer has to report the failure.
func TestTheSnapshotOfAMissingFileIsAnError(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	createTable(t, d)

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()

	// The file of the baseline is gone: the producer cannot open it.
	if err := os.Remove(theSnapshotFile(t, dir)); err != nil {
		t.Fatalf("remove the file of the baseline: %v", err)
	}
	if _, _, err := p.Snapshot(context.Background()); err == nil {
		t.Fatal("the producer opened a file that is gone")
	}
}

// TestTheReaderOfTheOldBaselineDoesNotRemoveTheNewOne checks that the reader
// of a baseline that is gone does not remove the baseline of the stream.
//
// The stream was reset while the peer read the old baseline: the reader of the
// old baseline gives it back when it is done.
func TestTheReaderOfTheOldBaselineDoesNotRemoveTheNewOne(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	createTable(t, d)

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, old, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer old.Close()

	// The stream is reset: the baseline of the old stream is of no use.
	if err := sp.Reset(context.Background(), sp.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	_, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()

	// The reader of the old baseline is done: the baseline of the stream
	// stays.
	if err := old.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("the directory holds %d files, want the file of the baseline", len(entries))
	}
}

// TestTheBaselineOfTheStreamThatIsGoneIsDiscarded checks that the producer
// does not hand out the baseline of a stream that was reset.
//
// The baseline belongs to the stream it was produced in: the peers that ask
// for one need the state of the database of the stream that is there now.
func TestTheBaselineOfTheStreamThatIsGoneIsDiscarded(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	createTable(t, d)
	insert(t, d, "first")

	dir := t.TempDir()
	p, err := New(Config{Dir: dir, DatabaseID: "app.db", StreamID: 1}, d, sp, &idleCapture{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, r, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r.Close()

	// The stream is reset: the epoch is raised and the baseline of the old
	// stream is of no use any more.
	if err := sp.Reset(context.Background(), sp.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	meta, r2, err := p.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer r2.Close()
	if meta.Epoch != sp.Epoch() {
		t.Errorf("the baseline names the epoch %d, want the epoch %d of the stream", meta.Epoch, sp.Epoch())
	}
}
