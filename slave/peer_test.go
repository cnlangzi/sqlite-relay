package slave

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// startSource starts a source that serves its listener.
//
// It returns the address of the listener.
func startSource(t *testing.T, cfg Config, src protocol.SegmentSource, provider protocol.SnapshotProvider) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s, err := protocol.NewSourceWithSnapshot(cfg.Protocol, src, provider)
	if err != nil {
		t.Fatalf("NewSourceWithSnapshot: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go s.Serve(ctx, ln)
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

// startPeer opens a replica and lets it run.
//
// The cleanup waits for the peer to stop: the peer writes into its
// directory, the removal of the directory must not race with it.
func startPeer(t *testing.T, cfg Config, addr string) *Peer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	p, err := Open(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx, addr)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return p
}

// testSnapshotProvider returns a provider that sends the bytes of a
// database as the snapshot of the source.
func testSnapshotProvider(t *testing.T, path, databaseID string, epoch, baseline uint64) *fakeProvider {
	t.Helper()
	return &fakeProvider{
		meta: protocol.SnapshotMeta{
			FormatVersion: 1,
			DatabaseID:    segment.DatabaseID(databaseID),
			StreamID:      1,
			Epoch:         epoch,
			BaselineSeq:   baseline,
			PageSize:      testPageSize,
		},
		data: mustRead(t, path),
	}
}

// TestTheReplicaRefusesTheFullMode checks that a replica does not join in
// the full mode: it serves the increments of the stream to its readers.
func TestTheReplicaRefusesTheFullMode(t *testing.T) {
	cfg := testConfig(t, t.TempDir())
	cfg.Protocol.Mode = protocol.ModeFull
	if _, err := Open(context.Background(), cfg); err == nil {
		t.Fatal("the replica accepted the full mode")
	}
}

// TestThePeerInstallsTheSnapshotAndAppliesTheStream checks that the replica
// takes the snapshot of the source as its baseline and that the stream that
// follows it is applied.
func TestThePeerInstallsTheSnapshotAndAppliesTheStream(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	// The replica takes the snapshot as its baseline.
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the replica applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}
	if p.Stats().Epoch != 3 {
		t.Errorf("the epoch of the replica is %d, want 3", p.Stats().Epoch)
	}
	replica := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if rows := query(t, replica); len(rows) != 1 || rows[0] != "first" {
		t.Errorf("the replica holds %v, want the rows of the snapshot", rows)
	}

	// The stream that follows the baseline is applied.
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 11 }) {
		t.Fatalf("the replica applied the sequence number %d, want 11", p.Stats().AppliedSeq)
	}
	if rows := query(t, replica); len(rows) != 2 {
		t.Errorf("the replica holds %v, want the rows of the primary", rows)
	}
}

// TestThePeerAsksForANewSnapshotWhenTheStreamIsBroken checks that the replica
// takes a new baseline when the stream of the source is not continuous any
// more.
func TestThePeerAsksForANewSnapshotWhenTheStreamIsBroken(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the replica applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	// The stream of the source is reset, the epoch of the source changes.
	src.mu.Lock()
	src.epoch = 5
	src.mu.Unlock()
	provider.mu.Lock()
	provider.meta.Epoch = 5
	provider.meta.BaselineSeq = 20
	provider.mu.Unlock()

	// The segment of the new stream does not belong to the stream of the
	// replica, the replica asks for a new snapshot.
	write(t, primary, "second")
	tx := transaction(t, primary, 21)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 5, 21, tx)
	src.add(protocol.Segment{SeqStart: 21, SeqEnd: 21, Epoch: 5, Bytes: seg})

	// The replica takes the new baseline. The segment that follows it may
	// already be applied when the baseline is noticed.
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq >= 20 }) {
		t.Fatalf("the replica applied the sequence number %d, want the baseline 20", p.Stats().AppliedSeq)
	}
	if p.Stats().Epoch != 5 {
		t.Errorf("the epoch of the replica is %d, want 5", p.Stats().Epoch)
	}
	if p.Stats().SnapshotRequired == 0 {
		t.Error("the replica did not ask for a snapshot")
	}
	// The replica holds a new baseline: the failure of the old one is over.
	// The time of the failure stays.
	if !waitFor(t, func() bool { return p.Stats().LastError == "" }) {
		t.Errorf("the replica holds the failure %q although it holds a new baseline", p.Stats().LastError)
	}
	if p.Stats().LastErrorAt.IsZero() {
		t.Error("the replica does not remember when the baseline broke")
	}
}

// mustRead returns the bytes of a file.
func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}
