package source

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// brokenTestSpool creates a spool whose stream has a hole: the lowest
// sequence number cannot be read from it.
func brokenTestSpool(t *testing.T) *spool.Spool {
	t.Helper()
	root := t.TempDir()
	cfg := spool.Config{Root: root, DatabaseID: testDatabaseID, Mode: spool.ModeFull}
	s, err := spool.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("spool.Open: %v", err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		tx := spool.Tx{
			Pos:         spool.Pos{Salt1: 7, Salt2: 9, Frame: seq, WALOffset: int64(seq) * 4096},
			CommitPages: 1,
			Pages:       []spool.Page{{Pgno: 1, Data: make([]byte, 4096)}},
		}
		if err := s.Append(context.Background(), tx); err != nil {
			t.Fatalf("Append(%d): %v", seq, err)
		}
		if err := s.Flush(context.Background()); err != nil {
			t.Fatalf("Flush(%d): %v", seq, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	middle := filepath.Join(root, testDatabaseID, "segments", "0000000000000002-0000000000000002.seg")
	if err := os.Remove(middle); err != nil {
		t.Fatalf("remove the middle segment: %v", err)
	}
	broken, err := spool.Open(context.Background(), cfg)
	if !errors.Is(err, spool.ErrStreamBroken) {
		t.Fatalf("spool.Open returned %v, want ErrStreamBroken", err)
	}
	if broken == nil {
		t.Fatal("the broken spool is missing")
	}
	t.Cleanup(func() { _ = broken.Close() })
	return broken
}

// emptySegmentSource is a source of segments without increments for the
// snapshot session of the test.
type emptySegmentSource struct {
	epoch uint64
}

func (s *emptySegmentSource) Epoch() uint64              { return s.epoch }
func (s *emptySegmentSource) OldestSeq() (uint64, error) { return 0, nil }
func (s *emptySegmentSource) SegmentsAfter(context.Context, uint64, int64) ([]protocol.Segment, error) {
	return nil, nil
}

// blockingSnapshotProvider serves a snapshot whose bytes never finish while
// the test holds block.
type blockingSnapshotProvider struct {
	meta  protocol.SnapshotMeta
	data  []byte
	block chan struct{}
}

func (p *blockingSnapshotProvider) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	meta := p.meta
	meta.Bytes = uint64(len(p.data))
	meta.Checksum = sha256.Sum256(p.data)
	return meta, &blockingReaderAt{data: p.data, block: p.block}, nil
}

type blockingReaderAt struct {
	data  []byte
	block chan struct{}
}

func (r *blockingReaderAt) Read([]byte) (int, error) { return 0, io.EOF }
func (r *blockingReaderAt) Close() error             { return nil }
func (r *blockingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	<-r.block
	if off < 0 || off >= int64(len(r.data)) {
		return 0, io.EOF
	}
	return copy(p, r.data[off:]), nil
}

// TestTheOldestSeqFailureIsNotAGap checks that a spool whose lowest sequence
// number cannot be read reports the failure instead of a sequence number and
// that the snapshot sessions are not judged against a gap in that round.
func TestTheOldestSeqFailureIsNotAGap(t *testing.T) {
	broken := brokenTestSpool(t)
	if _, err := protocol.NewSpoolSource(broken).OldestSeq(); err == nil {
		t.Fatal("OldestSeq succeeded on a broken spool")
	}
	p := &Peer{sp: broken, spoolSrc: protocol.NewSpoolSource(broken)}
	if _, ok := p.oldestSeq(); ok {
		t.Error("oldestSeq reported a gap for a broken spool")
	}

	dir := t.TempDir()
	cfg := testConfig(t, dir)
	meta := protocol.SnapshotMeta{
		FormatVersion: 1,
		DatabaseID:    segment.DatabaseID(testDatabaseID),
		StreamID:      1,
		Epoch:         broken.Epoch(),
		PageSize:      4096,
	}
	block := make(chan struct{})
	provider := &blockingSnapshotProvider{meta: meta, data: make([]byte, 4096), block: block}
	proto, err := protocol.NewSourceWithSnapshot(cfg.Protocol, &emptySegmentSource{epoch: meta.Epoch}, provider)
	if err != nil {
		t.Fatalf("NewSourceWithSnapshot: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go proto.Serve(serveCtx, ln)
	t.Cleanup(func() { _ = ln.Close() })
	t.Cleanup(func() { close(block) })

	sink := &peerSink{epoch: meta.Epoch, limit: ^uint64(0)}
	startTestPeer(t, cfg, "peer-2", sink, ln.Addr().String())
	transfers := func() int {
		n := 0
		for _, sess := range proto.SnapshotSessions() {
			if sess.PeerID == "peer-2" && sess.Transferring {
				n++
			}
		}
		return n
	}
	if !waitFor(t, func() bool { return transfers() > 0 }) {
		t.Fatal("the source holds no transferring snapshot session")
	}
	p.sp = broken
	p.spoolSrc = protocol.NewSpoolSource(broken)
	p.proto = proto
	p.checkSnapshotSessions()
	if got := transfers(); got == 0 {
		t.Error("checkSnapshotSessions closed the snapshot session on an unreadable lowest sequence number")
	}
}
