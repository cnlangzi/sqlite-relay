package spool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// pageSize is the size of the pages the tests write.
const pageSize = 512

// syncCounter counts the calls of the sync seam of a spool.
type syncCounter struct {
	segmentFiles int
	segmentDirs  int
	otherFiles   int
	otherDirs    int
}

// install replaces the sync seam of the spool with counters.
func (c *syncCounter) install(s *Spool) {
	fileSync, dirSync := s.syncFile, s.syncDir
	s.syncFile = func(path string, f *os.File) error {
		if strings.HasPrefix(path, s.segDir+string(filepath.Separator)) || strings.HasPrefix(path, s.tmpDir+string(filepath.Separator)) {
			c.segmentFiles++
		} else {
			c.otherFiles++
		}
		return fileSync(path, f)
	}
	s.syncDir = func(path string) error {
		if path == s.segDir {
			c.segmentDirs++
		} else {
			c.otherDirs++
		}
		return dirSync(path)
	}
}

// total returns the number of the calls of the seam.
func (c *syncCounter) total() int {
	return c.segmentFiles + c.segmentDirs + c.otherFiles + c.otherDirs
}

// newTestSpool opens a spool in a fresh directory.
func newTestSpool(t *testing.T, cfg Config) *Spool {
	t.Helper()
	if cfg.Root == "" {
		cfg.Root = t.TempDir()
	}
	if cfg.DatabaseID == "" {
		cfg.DatabaseID = "app.db"
	}
	s, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// testTx returns a transaction with the given sequence number and pages.
func testTx(seq uint64, pages int) Tx {
	tx := Tx{
		Pos:         Pos{Salt1: 7, Salt2: 9, Frame: seq, WALOffset: int64(seq) * 4096},
		CommitPages: 4,
	}
	for i := range pages {
		data := make([]byte, pageSize)
		for j := range data {
			data[j] = byte(seq + uint64(i) + uint64(j))
		}
		tx.Pages = append(tx.Pages, Page{Pgno: uint32(i + 1), Data: data})
	}
	return tx
}

// appendTx appends a transaction and fails the test when it does not work.
func appendTx(t *testing.T, s *Spool, tx Tx) {
	t.Helper()
	if err := s.Append(context.Background(), tx); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func TestOpenNeedsRootAndDatabaseID(t *testing.T) {
	if _, err := Open(context.Background(), Config{DatabaseID: "app.db"}); err == nil {
		t.Error("a spool without a root directory was opened")
	}
	if _, err := Open(context.Background(), Config{Root: t.TempDir()}); err == nil {
		t.Error("a spool without a database ID was opened")
	}
	if _, err := Open(context.Background(), Config{Root: t.TempDir(), DatabaseID: "a/b"}); err == nil {
		t.Error("a spool with a path separator in the database ID was opened")
	}
}

func TestConfigDefaults(t *testing.T) {
	cfg := Config{Root: "/tmp/relay", DatabaseID: "app.db"}.withDefaults()
	if cfg.Mode != ModeOff {
		t.Errorf("the mode is %v, want OFF", cfg.Mode)
	}
	if cfg.SyncInterval != time.Second {
		t.Errorf("the sync interval is %v, want 1s", cfg.SyncInterval)
	}
	if cfg.SyncBytes != 4<<20 {
		t.Errorf("the sync bytes are %d, want 4MiB", cfg.SyncBytes)
	}
	if cfg.SegmentMaxBytes != 8<<20 {
		t.Errorf("the size of a segment is %d, want 8MiB", cfg.SegmentMaxBytes)
	}
	if cfg.MaxBytes != 1<<30 {
		t.Errorf("the limit of the spool is %d, want 1GiB", cfg.MaxBytes)
	}
	if cfg.WarnBytes != 512<<20 {
		t.Errorf("the warning is at %d bytes, want 512MiB", cfg.WarnBytes)
	}
	if cfg.Retention != 0 {
		t.Errorf("the retention is %v, want 0", cfg.Retention)
	}
}

// TestTheThresholdsOfTheSpoolHaveDefaults checks that the spool has a limit
// and a warning line.
//
// A spool without them grows until the disk is full.
func TestTheThresholdsOfTheSpoolHaveDefaults(t *testing.T) {
	s := newTestSpool(t, Config{})
	st := s.Stats()
	if st.WarnBytes != 512<<20 {
		t.Errorf("the spool warns at %d bytes, want 512MiB", st.WarnBytes)
	}
	if st.MaxBytes != 1<<30 {
		t.Errorf("the spool stops at %d bytes, want 1GiB", st.MaxBytes)
	}
	// A threshold that is not greater than zero is the default.
	s = newTestSpool(t, Config{WarnBytes: -1, MaxBytes: -1})
	st = s.Stats()
	if st.WarnBytes != 512<<20 || st.MaxBytes != 1<<30 {
		t.Errorf("the thresholds of the spool are %d and %d bytes, want 512MiB and 1GiB",
			st.WarnBytes, st.MaxBytes)
	}
}

func TestDefaultModeIsOff(t *testing.T) {
	s := newTestSpool(t, Config{})
	if s.Stats().Mode != ModeOff {
		t.Errorf("the mode is %v, want OFF", s.Stats().Mode)
	}
}

func TestDirectoryLayout(t *testing.T) {
	root := t.TempDir()
	s := newTestSpool(t, Config{Root: root, DatabaseID: "app.db"})
	appendTx(t, s, testTx(1, 1))
	appendTx(t, s, testTx(2, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	dir := filepath.Join(root, "app.db")
	for _, sub := range []string{"segments", "tmp", "state", "peers"} {
		if info, err := os.Stat(filepath.Join(dir, sub)); err != nil || !info.IsDir() {
			t.Errorf("the directory %s is missing", sub)
		}
	}
	seg := filepath.Join(dir, "segments", "0000000000000001-0000000000000002.seg")
	if _, err := os.Stat(seg); err != nil {
		t.Errorf("the segment %s is missing: %v", seg, err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "tmp"))
	if err != nil {
		t.Fatalf("read the temporary directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("the temporary directory holds %d files, want 0", len(entries))
	}
	for _, name := range []string{"stream.json", "capture.json"} {
		if _, err := os.Stat(filepath.Join(dir, "state", name)); err != nil {
			t.Errorf("the state file %s is missing: %v", name, err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "peers", "peer-1.ack")); err != nil {
		t.Errorf("the acknowledgement of the peer is missing: %v", err)
	}
}

func TestNoSegmentUsesTheLtxExtension(t *testing.T) {
	s := newTestSpool(t, Config{})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	entries, err := os.ReadDir(s.segDir)
	if err != nil {
		t.Fatalf("read the segments directory: %v", err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".ltx") {
			t.Errorf("the segment %s uses the extension of another format", e.Name())
		}
		if !strings.HasSuffix(e.Name(), ".seg") {
			t.Errorf("the segment %s does not use the extension of the segments", e.Name())
		}
	}
}

func TestOffModePublishesWithoutSyncing(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeOff})
	counter := &syncCounter{}
	counter.install(s)

	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if counter.total() != 0 {
		t.Errorf("the mode OFF synced %d times, want 0", counter.total())
	}

	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 1 {
		t.Errorf("the durable sequence number is %d, want 1", ack.Seq)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 1 {
		t.Fatalf("the spool holds %d segments, want 1", len(segs))
	}
}

func TestFullModeSyncsTheFileAndTheDirectory(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	counter := &syncCounter{}
	counter.install(s)

	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if counter.segmentFiles != 1 {
		t.Errorf("the mode FULL synced %d segment files, want 1", counter.segmentFiles)
	}
	if counter.segmentDirs != 1 {
		t.Errorf("the mode FULL synced the segments directory %d times, want 1", counter.segmentDirs)
	}
}

func TestNormalModePublishesOnTheBarrier(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeNormal})
	counter := &syncCounter{}
	counter.install(s)

	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 0 {
		t.Errorf("the durable sequence number is %d before the barrier, want 0", ack.Seq)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 0 {
		t.Errorf("the spool holds %d segments before the barrier, want 0", len(segs))
	}

	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	ack, err = s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 3 {
		t.Errorf("the durable sequence number is %d after the barrier, want 3", ack.Seq)
	}
	segs, err = s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 3 {
		t.Errorf("the spool holds %d segments after the barrier, want 3", len(segs))
	}
	if counter.segmentFiles != 3 {
		t.Errorf("the barrier synced %d segment files, want 3", counter.segmentFiles)
	}
	if counter.segmentDirs != 1 {
		t.Errorf("the barrier synced the segments directory %d times, want 1", counter.segmentDirs)
	}
}

func TestDurableAckNamesTheLastTransaction(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 3 {
		t.Errorf("the durable sequence number is %d, want 3", ack.Seq)
	}
	want := testTx(3, 1).Pos
	if ack.Pos != want {
		t.Errorf("the durable position is %+v, want %+v", ack.Pos, want)
	}
}

func TestSegmentFullKeepsTheTransaction(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, SegmentMaxBytes: 700})
	appendTx(t, s, testTx(1, 1))

	err := s.Append(context.Background(), testTx(2, 1))
	if !errors.Is(err, ErrSegmentFull) {
		t.Fatalf("the append returned %v, want ErrSegmentFull", err)
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	appendTx(t, s, testTx(2, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 2 {
		t.Errorf("the durable sequence number is %d, want 2", ack.Seq)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 2 {
		t.Fatalf("the spool holds %d segments, want 2", len(segs))
	}
	if segs[0].SeqStart != 1 || segs[0].SeqEnd != 1 {
		t.Errorf("the first segment covers %d to %d, want 1 to 1", segs[0].SeqStart, segs[0].SeqEnd)
	}
	if segs[1].SeqStart != 2 || segs[1].SeqEnd != 2 {
		t.Errorf("the second segment covers %d to %d, want 2 to 2", segs[1].SeqStart, segs[1].SeqEnd)
	}
}

func TestSpoolFullRejectsTheWrite(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, MaxBytes: 1000})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}

	err = s.Append(context.Background(), testTx(2, 1))
	if !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("the append returned %v, want ErrSpoolFull", err)
	}
	after, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if after.Seq != ack.Seq {
		t.Errorf("the durable sequence number moved to %d, want %d", after.Seq, ack.Seq)
	}
}

// TestATransactionThatIsBiggerThanTheSpoolIsRejected checks that the spool
// refuses a transaction that is bigger than the whole spool.
//
// The transaction does not fit into the spool, not even when the spool is
// empty: the room the peers give back does not help. The refusal has its own
// error: the spool is not full, the transaction is too big.
func TestATransactionThatIsBiggerThanTheSpoolIsRejected(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, MaxBytes: 1000})
	before := s.Stats().Bytes

	tx := testTx(1, 4)
	err := s.Append(context.Background(), tx)
	if !errors.Is(err, ErrTxTooLarge) {
		t.Fatalf("the append returned %v, want ErrTxTooLarge", err)
	}
	if errors.Is(err, ErrSpoolFull) {
		t.Error("the append reported the spool as full")
	}
	size := TxSize(tx)
	if !strings.Contains(err.Error(), strconv.FormatInt(size, 10)) {
		t.Errorf("the error does not name the size of the transaction: %v", err)
	}
	if !strings.Contains(err.Error(), "1000") {
		t.Errorf("the error does not name the limit of the spool: %v", err)
	}
	if got := s.Stats().Bytes; got != before {
		t.Errorf("the spool holds %d bytes, want %d", got, before)
	}
}

func TestWarnBytesIsReported(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, WarnBytes: 1})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !s.Stats().Warn {
		t.Error("the spool does not warn about its size")
	}
}

func TestGarbageCollectionKeepsTheUnacknowledgedSegments(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}

	res, err := s.GC(context.Background(), s.Epoch(), 0)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 0 {
		t.Errorf("the collection removed %d segments, want 0", res.Segments)
	}
	if len(s.segs) != 3 {
		t.Errorf("the spool holds %d segments, want 3", len(s.segs))
	}

	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	res, err = s.GC(context.Background(), s.Epoch(), 2)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 2 {
		t.Errorf("the collection removed %d segments, want 2", res.Segments)
	}
	if len(s.segs) != 1 {
		t.Errorf("the spool holds %d segments, want 1", len(s.segs))
	}
	if s.segs[0].SeqEnd != 3 {
		t.Errorf("the spool keeps the segment that ends at %d, want 3", s.segs[0].SeqEnd)
	}
}

func TestGarbageCollectionKeepsTheSegmentsThatAreTooYoung(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, Retention: time.Hour})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 1); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	res, err := s.GC(context.Background(), s.Epoch(), 1)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 0 {
		t.Errorf("the collection removed %d segments, want 0", res.Segments)
	}
}

// TestTheCollectionRemovesEveryPublishedSegment checks that the collection
// removes the published segments of a stream that no peer holds.
//
// The retention of the configuration does not hold the segments back: no peer
// needs them.
func TestTheCollectionRemovesEveryPublishedSegment(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull, Retention: time.Hour})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 3 {
		t.Fatalf("the durable sequence number is %d, want 3", ack.Seq)
	}

	res, err := s.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if res.Segments != 3 {
		t.Errorf("the collection removed %d segments, want 3", res.Segments)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 0 {
		t.Errorf("the spool holds %d segments, want 0", len(segs))
	}
	entries, err := os.ReadDir(s.segDir)
	if err != nil {
		t.Fatalf("read the segments directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("the segments directory holds %d files, want 0", len(entries))
	}
	// The durable acknowledgement stays: the increments are in the spool.
	ack, err = s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 3 {
		t.Errorf("the durable sequence number is %d after the collection, want 3", ack.Seq)
	}
}

// TestTheCollectionDropsTheSegmentsThatItRemoved checks that the segments
// that are not on the disk any more are not counted by the spool.
//
// The collection stops at the first segment that it cannot remove: the
// segments before it are gone and their bytes are not in the spool.
func TestTheCollectionDropsTheSegmentsThatItRemoved(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	// The second segment cannot be removed: it is a directory that is not
	// empty.
	if err := os.Remove(segs[1].Path); err != nil {
		t.Fatalf("remove the segment: %v", err)
	}
	if err := os.Mkdir(segs[1].Path, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(segs[1].Path, "keep"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	if _, err := s.Collect(context.Background()); err == nil {
		t.Fatal("the collection removed a segment that cannot be removed")
	}
	segs, err = s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 2 {
		t.Fatalf("the spool holds %d segments, want 2", len(segs))
	}
	if segs[0].SeqEnd != 2 {
		t.Errorf("the spool holds the segment that ends at %d first, want 2", segs[0].SeqEnd)
	}
	if st := s.Stats(); st.Bytes != segs[0].Bytes+segs[1].Bytes {
		t.Errorf("the spool holds %d bytes, want %d", st.Bytes, segs[0].Bytes+segs[1].Bytes)
	}
}

// TestTheCollectionKeepsTheSequenceNumbers checks that the stream continues
// where it ended after the collection.
//
// The acknowledgements of the peers name the sequence numbers of the
// segments that are gone: the numbers may not be used again.
func TestTheCollectionKeepsTheSequenceNumbers(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Root: root, DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if _, err := s.Collect(context.Background()); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	s2 := reopen(t, s, cfg)
	appendTx(t, s2, testTx(4, 1))
	if err := s2.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	segs, err := s2.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 1 {
		t.Fatalf("the spool holds %d segments, want 1", len(segs))
	}
	if segs[0].SeqStart != 4 {
		t.Errorf("the segment of the stream starts at the sequence number %d, want 4", segs[0].SeqStart)
	}
}

// TestTheCollectionKeepsTheSegmentsThatWereNotPublished checks that the
// collection does not touch the segments that wait for the barrier.
//
// A segment that was not published holds no increment that is durable.
func TestTheCollectionKeepsTheSegmentsThatWereNotPublished(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeNormal})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	appendTx(t, s, testTx(2, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if _, err := s.Collect(context.Background()); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 0 {
		t.Errorf("the spool holds %d segments, want 0", len(segs))
	}
	entries, err := os.ReadDir(s.tmpDir)
	if err != nil {
		t.Fatalf("read the temporary directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("the temporary directory holds %d files, want 1", len(entries))
	}
}

func TestPeerAckThatWentBackRemovesLess(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 3); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	// The acknowledgement of the peer went back.
	state, err := s.readAckState("peer-1")
	if err != nil {
		t.Fatalf("read the acknowledgement: %v", err)
	}
	state.Seq = 1
	b, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("encode the acknowledgement: %v", err)
	}
	if err := os.WriteFile(s.ackPath("peer-1"), b, 0o644); err != nil {
		t.Fatalf("write the acknowledgement: %v", err)
	}
	ack, err := s.PeerAckSeq("peer-1")
	if err != nil {
		t.Fatalf("PeerAckSeq: %v", err)
	}
	if ack != 1 {
		t.Errorf("the acknowledgement is %d, want 1", ack)
	}
	res, err := s.GC(context.Background(), s.Epoch(), 1)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 1 {
		t.Errorf("the collection removed %d segments, want 1", res.Segments)
	}
	if len(s.segs) != 2 {
		t.Errorf("the spool holds %d segments, want 2", len(s.segs))
	}
}

func TestResetEmptiesTheSpool(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 1); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	epoch := s.Epoch()

	if err := s.Reset(context.Background(), s.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if s.Epoch() != epoch+1 {
		t.Errorf("the epoch is %d after the reset, want %d", s.Epoch(), epoch+1)
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 0 {
		t.Errorf("the durable sequence number is %d after the reset, want 0", ack.Seq)
	}
	peerAck, err := s.PeerAckSeq("peer-1")
	if err != nil {
		t.Fatalf("PeerAckSeq: %v", err)
	}
	if peerAck != 0 {
		t.Errorf("the acknowledgement of the peer is %d after the reset, want 0", peerAck)
	}
	for _, dir := range []string{s.segDir, s.tmpDir} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		if len(entries) != 0 {
			t.Errorf("the directory %s holds %d files after the reset, want 0", dir, len(entries))
		}
	}
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ack, err = s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 1 {
		t.Errorf("the durable sequence number is %d after the reset, want 1", ack.Seq)
	}
}

// TestTheOldestSequenceNumberIsTheStartOfTheFirstSegment checks that the
// spool names the transactions it can still provide.
//
// The lowest sequence number of the spool is the start of the first segment
// it holds: a peer whose baseline is below it has the transactions it needs.
func TestTheOldestSequenceNumberIsTheStartOfTheFirstSegment(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	oldest, err := s.OldestSeq()
	if err != nil {
		t.Fatalf("OldestSeq: %v", err)
	}
	if oldest != 1 {
		t.Errorf("the lowest sequence number of the spool is %d, want 1", oldest)
	}
}

// TestTheOldestSequenceNumberReportsTheGapAfterARestart checks that the
// spool reports the gap that the collection left behind.
//
// The segments of the stream are gone: the spool provides nothing. The number
// of the next transaction is the gap: a peer whose baseline is below it
// cannot close it.
//
// The runtime that comes up after a restart does not know the durable
// acknowledgement of the spool any more: the number of the next transaction
// is the only thing that names the gap.
func TestTheOldestSequenceNumberReportsTheGapAfterARestart(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Root: root, DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if _, err := s.Collect(context.Background()); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	s2 := reopen(t, s, cfg)
	oldest, err := s2.OldestSeq()
	if err != nil {
		t.Fatalf("OldestSeq: %v", err)
	}
	if oldest != 4 {
		t.Errorf("the lowest sequence number of the spool is %d, want 4", oldest)
	}
}

func TestStatsMatchTheDisk(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 2 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	st := s.Stats()
	if st.Mode != ModeFull {
		t.Errorf("the mode is %v, want FULL", st.Mode)
	}
	if st.Segments != 2 {
		t.Errorf("the spool holds %d segments, want 2", st.Segments)
	}
	if st.DurableSeq != 2 {
		t.Errorf("the durable sequence number is %d, want 2", st.DurableSeq)
	}
	if st.UnackedSegments != 2 {
		t.Errorf("the spool holds %d unacknowledged segments, want 2", st.UnackedSegments)
	}
	if st.UnackedBytes != st.Bytes {
		t.Errorf("the unacknowledged bytes are %d, the spool holds %d bytes", st.UnackedBytes, st.Bytes)
	}
	var size int64
	entries, err := os.ReadDir(s.segDir)
	if err != nil {
		t.Fatalf("read the segments directory: %v", err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", e.Name(), err)
		}
		size += info.Size()
	}
	if st.Bytes != size {
		t.Errorf("the spool holds %d bytes, the segments hold %d bytes", st.Bytes, size)
	}
	if st.DiskFreeBytes <= 0 {
		t.Errorf("the file system has %d bytes left", st.DiskFreeBytes)
	}
	if st.Broken {
		t.Error("the spool reports a broken stream")
	}
}

func TestPendingReportsTheWork(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeNormal})
	appendTx(t, s, testTx(1, 1))
	pending, err := s.Pending()
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if pending.Segments != 1 {
		t.Errorf("the spool holds %d pending segments, want 1", pending.Segments)
	}
	if pending.OpenBytes == 0 {
		t.Error("the segment that is open holds no bytes")
	}
	if pending.Age <= 0 {
		t.Error("the pending segment has no age")
	}
}

func TestARenameThatFailsDoesNotAdvanceTheAck(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	appendTx(t, s, testTx(1, 1))

	// The segments directory cannot be written into.
	if err := os.Chmod(s.segDir, 0o500); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	defer os.Chmod(s.segDir, 0o755)

	if err := s.Flush(context.Background()); err == nil {
		t.Fatal("the flush succeeded although the segment could not be published")
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 0 {
		t.Errorf("the durable sequence number is %d, want 0", ack.Seq)
	}
}

func TestADirectorySyncThatFailsDoesNotAdvanceTheAck(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	dirSync := s.syncDir
	s.syncDir = func(path string) error {
		if path == s.segDir {
			return errors.New("the directory cannot be synced")
		}
		return dirSync(path)
	}
	appendTx(t, s, testTx(1, 1))

	if err := s.Flush(context.Background()); err == nil {
		t.Fatal("the flush succeeded although the directory could not be synced")
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 0 {
		t.Errorf("the durable sequence number is %d, want 0", ack.Seq)
	}
}

func TestTheStateFilesAreReplacedAtomically(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 50 {
		if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), uint64(i+1)); err != nil {
			t.Fatalf("SetPeerAck: %v", err)
		}
		b, err := os.ReadFile(s.ackPath("peer-1"))
		if err != nil {
			t.Fatalf("read the acknowledgement: %v", err)
		}
		var state ackState
		if err := json.Unmarshal(b, &state); err != nil {
			t.Fatalf("the acknowledgement is not a complete file: %v", err)
		}
		if state.Seq != uint64(i+1) {
			t.Errorf("the acknowledgement holds the sequence number %d, want %d", state.Seq, i+1)
		}
	}
	entries, err := os.ReadDir(s.peerDir)
	if err != nil {
		t.Fatalf("read the peers directory: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("the peers directory holds %d files, want 1", len(entries))
	}
}

func TestTheSpoolDoesNotWriteOnItsOwn(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	before := filesOf(t, s.dir)
	time.Sleep(100 * time.Millisecond)
	after := filesOf(t, s.dir)
	if len(before) != len(after) {
		t.Fatalf("the spool holds %d files, want %d", len(after), len(before))
	}
	for path, info := range before {
		if after[path] != info {
			t.Errorf("the file %s changed without a call of the caller", path)
		}
	}
}

func TestAPublishThatFailsKeepsTheStreamContinuous(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Root: root, DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The segment cannot be published.
	appendTx(t, s, testTx(2, 1))
	if err := os.Chmod(s.segDir, 0o500); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	err := s.Flush(context.Background())
	if err := os.Chmod(s.segDir, 0o755); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err == nil {
		t.Fatal("the flush succeeded although the segment could not be published")
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 1 {
		t.Errorf("the durable sequence number is %d, want 1", ack.Seq)
	}

	// The next flush publishes the segment that waited.
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ack, err = s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 2 {
		t.Errorf("the durable sequence number is %d, want 2", ack.Seq)
	}

	// The stream of the segments has no hole.
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s2, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s2.Close()
	segs, err := s2.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 2 {
		t.Fatalf("the spool holds %d segments, want 2", len(segs))
	}
	if segs[1].SeqStart != 2 {
		t.Errorf("the second segment starts at %d, want 2", segs[1].SeqStart)
	}
}

func TestResetBringsABrokenStreamBack(t *testing.T) {
	root := t.TempDir()
	cfg := Config{Root: root, DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	// The stream is at the epoch 1 after the first reset.
	if err := s.Reset(context.Background(), s.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	epoch := s.Epoch()
	fillSpool(t, s, 3)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	middle := filepath.Join(root, "app.db", "segments", "0000000000000002-0000000000000002.seg")
	if err := os.Remove(middle); err != nil {
		t.Fatalf("remove the segment: %v", err)
	}
	broken, err := Open(context.Background(), cfg)
	if !errors.Is(err, ErrStreamBroken) {
		t.Fatalf("Open returned %v, want ErrStreamBroken", err)
	}
	defer broken.Close()

	if err := broken.Reset(context.Background(), broken.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if broken.Epoch() <= epoch {
		t.Errorf("the epoch is %d after the reset, want more than %d", broken.Epoch(), epoch)
	}
	appendTx(t, broken, testTx(1, 1))
	if err := broken.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ack, err := broken.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 1 {
		t.Errorf("the durable sequence number is %d, want 1", ack.Seq)
	}
}

func TestADirectorySyncThatFailsIsRetried(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeNormal})
	dirSync := s.syncDir
	failing := true
	s.syncDir = func(path string) error {
		if path == s.segDir && failing {
			return errors.New("the directory cannot be synced")
		}
		return dirSync(path)
	}
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := s.Sync(context.Background()); err == nil {
		t.Fatal("the barrier succeeded although the directory could not be synced")
	}
	ack, err := s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 0 {
		t.Errorf("the durable sequence number is %d, want 0", ack.Seq)
	}

	// The next barrier finishes the work of the failed one.
	failing = false
	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	ack, err = s.Durable()
	if err != nil {
		t.Fatalf("Durable: %v", err)
	}
	if ack.Seq != 1 {
		t.Errorf("the durable sequence number is %d, want 1", ack.Seq)
	}
}

func TestTheBarrierIsNotDueWithoutWork(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeNormal, SyncInterval: time.Millisecond})
	time.Sleep(5 * time.Millisecond)
	pending, err := s.Pending()
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if pending.Due {
		t.Error("the barrier is due although no segment waits for it")
	}
	appendTx(t, s, testTx(1, 1))
	pending, err = s.Pending()
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if !pending.Due {
		t.Error("the barrier is not due although a segment waits for it")
	}
}

func TestTheSpoolIsClosedAfterClose(t *testing.T) {
	s := newTestSpool(t, Config{})
	appendTx(t, s, testTx(1, 1))
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Append(context.Background(), testTx(2, 1)); err == nil {
		t.Error("the append worked after the spool was closed")
	}
	if err := s.Flush(context.Background()); err == nil {
		t.Error("the flush worked after the spool was closed")
	}
}

// filesOf returns the size and the modification time of every file below
// the directory.
func filesOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		out[path] = fmt.Sprintf("%d %d", info.Size(), info.ModTime().UnixNano())
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return out
}

// TestTheAcknowledgementOfTheOldStreamIsNotWrittenAfterAReset checks that
// the acknowledgement of a peer of the old stream does not land in the new
// stream.
//
// The stream moved on between the read of the acknowledgement and the write
// of it: the acknowledgement belongs to a stream that is gone and it may not
// be used to collect the segments of the new one.
func TestTheAcknowledgementOfTheOldStreamIsNotWrittenAfterAReset(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	epoch := s.Epoch()
	if err := s.Reset(context.Background(), epoch+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	err := s.SetPeerAck(context.Background(), "peer-1", epoch, 1)
	if !errors.Is(err, ErrWrongEpoch) {
		t.Errorf("the acknowledgement of the old stream returned %v, want the error of the wrong epoch", err)
	}
	seq, err := s.PeerAckSeq("peer-1")
	if err != nil {
		t.Fatalf("PeerAckSeq: %v", err)
	}
	if seq != 0 {
		t.Errorf("the acknowledgement of the peer is %d, want 0", seq)
	}
}

// TestTheCollectionOfTheOldStreamRemovesNothing checks that the threshold of
// another generation does not remove the segments of the stream that is
// alive.
//
// The stream moved on between the read of the threshold and the collection:
// the threshold belongs to a stream that is gone and it says nothing about
// the segments of the new one.
func TestTheCollectionOfTheOldStreamRemovesNothing(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	epoch := s.Epoch()
	if err := s.Reset(context.Background(), epoch+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	appendTx(t, s, testTx(1, 1))
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := s.GC(context.Background(), epoch, 0); !errors.Is(err, ErrWrongEpoch) {
		t.Errorf("the collection of the old stream returned %v, want the error of the wrong epoch", err)
	}
	segs, err := s.Segments()
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segs) != 1 {
		t.Errorf("the spool holds %d segments, want 1", len(segs))
	}
}

// TestTheAcknowledgementsOfThePeersAreApart checks that the spool keeps the
// acknowledgement of every peer and that it reads them back after a
// restart.
func TestTheAcknowledgementsOfThePeersAreApart(t *testing.T) {
	cfg := Config{Root: t.TempDir(), DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-2", s.Epoch(), 1); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}

	acks, err := s.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 2 {
		t.Fatalf("the spool knows %d peers, want 2", len(acks))
	}
	if acks[0].ID != "peer-1" || acks[0].Seq != 2 {
		t.Errorf("the acknowledgement of the first peer is %+v, want peer-1 at 2", acks[0])
	}
	if acks[1].ID != "peer-2" || acks[1].Seq != 1 {
		t.Errorf("the acknowledgement of the second peer is %+v, want peer-2 at 1", acks[1])
	}
	if seq, err := s.PeerAckSeq("peer-1"); err != nil || seq != 2 {
		t.Errorf("the acknowledgement of the first peer is %d (%v), want 2", seq, err)
	}
	if seq, err := s.PeerAckSeq("peer-2"); err != nil || seq != 1 {
		t.Errorf("the acknowledgement of the second peer is %d (%v), want 1", seq, err)
	}
	// The threshold is the sequence number every peer acknowledged.
	if st := s.Stats(); st.PeerAckSeq != 1 {
		t.Errorf("the threshold is %d, want 1", st.PeerAckSeq)
	}

	// The acknowledgements survive a restart of the spool.
	s2 := reopen(t, s, cfg)
	acks, err = s2.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 2 || acks[0].Seq != 2 || acks[1].Seq != 1 {
		t.Errorf("the acknowledgements are %+v, want peer-1 at 2 and peer-2 at 1", acks)
	}
}

// TestTheCollectionWaitsForEveryPeer checks that a segment that one peer did
// not acknowledge is kept.
func TestTheCollectionWaitsForEveryPeer(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 2 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-2", s.Epoch(), 1); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}

	// The threshold is the sequence number every peer acknowledged: the
	// segment that the second peer did not acknowledge is kept.
	res, err := s.GC(context.Background(), s.Epoch(), 1)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 1 {
		t.Errorf("the collection removed %d segments, want 1", res.Segments)
	}
	if len(s.segs) != 1 {
		t.Errorf("the spool holds %d segments, want 1", len(s.segs))
	}

	// The second peer caught up: the segment is collected.
	if err := s.SetPeerAck(context.Background(), "peer-2", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	res, err = s.GC(context.Background(), s.Epoch(), 2)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 1 {
		t.Errorf("the collection removed %d segments, want 1", res.Segments)
	}
	if len(s.segs) != 0 {
		t.Errorf("the spool holds %d segments, want 0", len(s.segs))
	}
}

// TestTheAcknowledgementsOfTheOldStreamDoNotCount checks that the
// acknowledgements of a stream that was reset do not count.
func TestTheAcknowledgementsOfTheOldStreamDoNotCount(t *testing.T) {
	s := newTestSpool(t, Config{Mode: ModeFull})
	for i := range 3 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 3); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-2", s.Epoch(), 3); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}

	if err := s.Reset(context.Background(), s.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if seq, err := s.PeerAckSeq("peer-1"); err != nil || seq != 0 {
		t.Errorf("the acknowledgement of the first peer is %d (%v), want 0", seq, err)
	}
	if st := s.Stats(); st.PeerAckSeq != 0 {
		t.Errorf("the threshold is %d, want 0", st.PeerAckSeq)
	}
	acks, err := s.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 0 {
		t.Errorf("the spool knows %d peers after the reset, want 0", len(acks))
	}
}

// TestThePeerIDMayNotNameAFileOutsideOfThePeersDirectory checks that a peer
// that is not named by a file of the peers directory is not one.
func TestThePeerIDMayNotNameAFileOutsideOfThePeersDirectory(t *testing.T) {
	cfg := Config{Root: t.TempDir(), DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	if err := s.SetPeerAck(context.Background(), "../escape", s.Epoch(), 1); err == nil {
		t.Error("an acknowledgement with a path separator was written")
	}
	if err := s.SetPeerAck(context.Background(), "", s.Epoch(), 1); err == nil {
		t.Error("an acknowledgement without a name was written")
	}
	// A file of the peers directory that is not the acknowledgement of a
	// peer is left out.
	dir := filepath.Join(cfg.Root, cfg.DatabaseID, "peers")
	if err := os.WriteFile(filepath.Join(dir, "not-a-peer.txt"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write the file: %v", err)
	}
	acks, err := s.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 0 {
		t.Errorf("the spool knows %d peers, want 0", len(acks))
	}
}

// TestTheBrokenAcknowledgementOfAPeerHoldsTheThresholdBack checks that a
// peer whose acknowledgement file is broken holds the threshold back.
//
// The peer did not confirm anything: the segments it did not apply are kept.
func TestTheBrokenAcknowledgementOfAPeerHoldsTheThresholdBack(t *testing.T) {
	cfg := Config{Root: t.TempDir(), DatabaseID: "app.db", Mode: ModeFull}
	s := newTestSpool(t, cfg)
	for i := range 2 {
		appendTx(t, s, testTx(uint64(i+1), 1))
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	if err := s.SetPeerAck(context.Background(), "peer-1", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	if err := s.SetPeerAck(context.Background(), "peer-2", s.Epoch(), 2); err != nil {
		t.Fatalf("SetPeerAck: %v", err)
	}
	// The file of the first peer is broken.
	path := filepath.Join(cfg.Root, cfg.DatabaseID, "peers", "peer-1.ack")
	if err := os.WriteFile(path, []byte(`{"seq": 2, "epo`), 0o644); err != nil {
		t.Fatalf("write the acknowledgement: %v", err)
	}

	acks, err := s.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 2 {
		t.Fatalf("the spool knows %d peers, want 2", len(acks))
	}
	if acks[0].ID != "peer-1" || acks[0].Seq != 0 {
		t.Errorf("the acknowledgement of the first peer is %+v, want peer-1 at 0", acks[0])
	}
	// The threshold is the sequence number every peer acknowledged: the
	// broken file holds the threshold back.
	if st := s.Stats(); st.PeerAckSeq != 0 {
		t.Errorf("the threshold is %d, want 0", st.PeerAckSeq)
	}
	res, err := s.GC(context.Background(), s.Epoch(), 0)
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if res.Segments != 0 {
		t.Errorf("the collection removed %d segments, want 0", res.Segments)
	}
}
