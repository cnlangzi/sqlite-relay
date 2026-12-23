package source

import (
	"cmp"
	"context"
	"database/sql"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/internal/wal"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// testToken is the token of the tests.
const testToken = "the shared token of the tests"

// testDatabaseID is the name of the database of the tests.
const testDatabaseID = "primary.db"

// newTestDriver opens a driver on a fresh database.
func newTestDriver(t *testing.T, dir string) (*driver.Driver, string) {
	t.Helper()
	return newTestDriverWith(t, dir)
}

// newTestDriverWith opens a driver on a fresh database with the given
// options.
func newTestDriverWith(t *testing.T, dir string, opts ...driver.Option) (*driver.Driver, string) {
	t.Helper()
	path := filepath.Join(dir, testDatabaseID)
	d, err := driver.Open(context.Background(), append([]driver.Option{
		driver.WithDSN(path + "?_journal_mode=WAL"),
		driver.WithScanInterval(20 * time.Millisecond),
	}, opts...)...)
	if err != nil {
		t.Fatalf("open the driver: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return d, path
}

// reopenTestDriver opens a driver on the database of the tests again.
//
// The write-ahead log of the database is reset when the last connection of
// the database closes: the driver that opens it sees a new generation.
func reopenTestDriver(t *testing.T, path string) *driver.Driver {
	t.Helper()
	d, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("open the driver: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// testConfig returns the configuration of the runtime of the tests.
func testConfig(t *testing.T, dir string) Config {
	t.Helper()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte(testToken+"\n"), 0o600); err != nil {
		t.Fatalf("write the token: %v", err)
	}
	return Config{
		Spool: spool.Config{
			Root:         filepath.Join(dir, "spool"),
			Mode:         spool.ModeFull,
			SyncInterval: 10 * time.Millisecond,
		},
		Protocol: protocol.Config{
			TokenFile:  token,
			DatabaseID: testDatabaseID,
			StreamID:   1,
		},
		SnapshotDir:  filepath.Join(dir, "snapshots"),
		ScanInterval: 20 * time.Millisecond,
		GCInterval:   20 * time.Millisecond,
	}
}

// streamConfig returns the configuration of a runtime whose collection does not
// run.
//
// A runtime that never had a peer collects the segments of the spool as soon
// as they are published: the stream of the spool is gone. The tests that look
// at the stream switch the collection off.
func streamConfig(t *testing.T, dir string) Config {
	t.Helper()
	cfg := testConfig(t, dir)
	cfg.GCInterval = time.Hour
	return cfg
}

// smallSpoolDriver opens the driver of a runtime whose spool holds a few
// transactions only.
//
// The limit of the log of the primary database is below the limit of the
// spool: the limit of the spool has to be the bigger one. The periodic work
// of the driver does not run: the stream of the segments is not given up by
// the forced reclaim of the driver.
func smallSpoolDriver(t *testing.T, dir string) (*driver.Driver, string) {
	t.Helper()
	return newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(32<<10),
		driver.WithScanInterval(time.Hour),
	)
}

// smallSpoolDriverWithWork opens the driver of a runtime whose spool holds a
// few transactions only and whose periodic work runs.
//
// The periodic work of the driver writes the frames of the log that the
// capture acknowledged back into the database file: the frames that are in
// the spool do not hold the log. The reclaim gives up quickly: the frames
// that the capture did not take are not written back.
func smallSpoolDriverWithWork(t *testing.T, dir string) (*driver.Driver, string) {
	t.Helper()
	return newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(32<<10),
		driver.WithReclaimTimeout(50*time.Millisecond),
	)
}

// startPeer opens the runtime, lets it serve the listener and connects a peer
// that follows the stream.
//
// The peer takes the baseline of the stream: the capture starts and the writes
// that follow are captured.
func startPeer(t *testing.T, cfg Config) *Peer {
	t.Helper()
	p, addr := startPeerAt(t, cfg)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{limit: math.MaxUint64, epoch: streamEpoch(p)}, addr)
	// The peer took the baseline: the capture runs.
	if !waitFor(t, func() bool { return p.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	return p
}

// startRuntime opens the runtime and lets it serve the listener.
//
// The runtime captures nothing: no peer connects and the stream of the
// segments has no baseline.
func startRuntime(t *testing.T, cfg Config) *Peer {
	t.Helper()
	p, _ := startPeerAt(t, cfg)
	return p
}

// streamEpoch returns the epoch of the stream a peer of the runtime belongs to.
//
// The runtime raises the epoch of the stream when it opens a stream that is not
// alive: the peer belongs to the generation that is there.
func streamEpoch(p *Peer) uint64 {
	return p.Stats().Spool.Epoch
}

// startPeerAt opens the runtime, lets it serve the listener and returns the
// address of the listener.
func startPeerAt(t *testing.T, cfg Config) (*Peer, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { p.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go p.Run(ctx, ln)
	t.Cleanup(func() { ln.Close() })
	return p, ln.Addr().String()
}

// insert commits a transaction on the primary database.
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
		t.Fatalf("create the table: %v", err)
	}
}

// insertBlob commits a transaction that holds a blob of the given size.
//
// The transaction writes more pages than the spool of the tests may hold: it
// does not fit into the spool.
func insertBlob(t *testing.T, d *driver.Driver, size int) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	if _, err := db.Exec("INSERT INTO t(v) VALUES(zeroblob(?))", size); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

// testTx returns a transaction with the given sequence number and pages.
//
// The pages are the size of the pages of the primary database of the tests.
func testTx(seq uint64, pages int) spool.Tx {
	tx := spool.Tx{
		Pos:         spool.Pos{Salt1: 7, Salt2: 9, Frame: seq, WALOffset: int64(seq) * 4096},
		CommitPages: 4,
	}
	for i := range pages {
		tx.Pages = append(tx.Pages, spool.Page{Pgno: uint32(i + 1), Data: make([]byte, 4096)})
	}
	return tx
}

// rowCount returns the number of rows of the table of the tests.
func rowCount(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatalf("count the rows of %s: %v", path, err)
	}
	return n
}

// segmentTxs returns the transactions of the published segments of the spool.
//
// The transactions are ordered by their sequence number.
func segmentTxs(t *testing.T, root string) []segment.Tx {
	t.Helper()
	dir := filepath.Join(root, testDatabaseID, "segments")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read the segments directory: %v", err)
	}
	var out []segment.Tx
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".seg") {
			continue
		}
		seg, err := segment.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read the segment: %v", err)
		}
		out = append(out, seg.Txs...)
	}
	slices.SortFunc(out, func(a, b segment.Tx) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}

// waitFor waits until the condition holds or the timeout is over.
func waitFor(t *testing.T, cond func() bool) bool {
	t.Helper()
	return waitForIn(t, 10*time.Second, cond)
}

// waitForIn waits until the condition holds or the timeout is over.
func waitForIn(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// testSink is the sink of a peer that connects to the runtime.
//
// The sink applies nothing: it is the connection to the runtime that the
// tests look at.
type testSink struct {
	// epoch is the generation of the stream the sink is part of.
	epoch uint64
}

// Apply applies a transaction of the stream.
func (s *testSink) Apply(ctx context.Context, tx segment.Tx) error {
	return nil
}

// AppliedSeq returns the sequence number the sink applied.
func (s *testSink) AppliedSeq(ctx context.Context) (uint64, error) {
	return 0, nil
}

// Epoch returns the generation of the stream the sink is part of.
func (s *testSink) Epoch() uint64 {
	return s.epoch
}

// keepLogOpen opens a connection that keeps the write-ahead log of the
// database alive.
//
// The log is deleted when the last connection of the database closes: the
// connection keeps the frames of the log around while the driver is closed.
func keepLogOpen(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL")
	if err != nil {
		t.Fatalf("open the connection: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	return db
}

// checkpoint writes the frames of the write-ahead log back into the database
// file.
//
// The database file is consistent afterwards: a checkpoint that was
// interrupted leaves it with pages of two different states. The log keeps its
// frames.
func checkpoint(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec("PRAGMA wal_checkpoint(PASSIVE)"); err != nil {
		t.Fatalf("checkpoint the database: %v", err)
	}
}

// copyFile copies a file.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, b, 0o644); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

// truncateLog cuts the tail of the write-ahead log of the primary database.
//
// The frames of the log are lost: the primary database lost the transactions
// that were committed at the end of the log.
func truncateLog(t *testing.T, path string) {
	t.Helper()
	if err := os.Truncate(path, wal.HeaderSize+16); err != nil {
		t.Fatalf("truncate the write-ahead log: %v", err)
	}
}

// corruptLog writes garbage into the frame of the log at the given position.
//
// The frame fails the checksum of the log: the transactions that follow it
// are lost.
func corruptLog(t *testing.T, path string, pos spool.Pos) {
	t.Helper()
	hdr, err := wal.ReadHeader(path)
	if err != nil {
		t.Fatalf("read the header of the write-ahead log: %v", err)
	}
	off := int64(wal.HeaderSize) + int64(pos.Frame-1)*int64(hdr.FrameSize())
	garbage := make([]byte, hdr.PageSize)
	for i := range garbage {
		garbage[i] = 0xff
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open the write-ahead log: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt(garbage, off+int64(wal.FrameHeaderSize)); err != nil {
		t.Fatalf("write the write-ahead log: %v", err)
	}
}
