package source

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// fullSink is the sink of a peer that only wants a copy of the database.
//
// The sink installs the snapshot the source sends and it applies nothing of
// the stream.
type fullSink struct {
	mu sync.Mutex
	// commits counts the snapshots the sink installed.
	commits int
	// release is closed when the test lets the copy through. The copy is
	// held back while the channel is open: the file of it stays on the
	// disk.
	release chan struct{}
	// begun is closed when the sink takes the copy.
	begun chan struct{}
	once  sync.Once
}

func (s *fullSink) Apply(ctx context.Context, tx segment.Tx) error {
	return nil
}

func (s *fullSink) AppliedSeq(ctx context.Context) (uint64, error) {
	return 0, nil
}

func (s *fullSink) Epoch() uint64 {
	return 0
}

func (s *fullSink) NeedsSnapshot() bool {
	return true
}

func (s *fullSink) ResumeSnapshot() (protocol.SnapshotResume, bool) {
	return protocol.SnapshotResume{}, false
}

func (s *fullSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	if s.begun != nil {
		s.once.Do(func() { close(s.begun) })
	}
	return &heldWriter{release: s.release, writer: discardSnapshotWriter{lanes: lanes}}, nil
}

// DiscardSnapshot throws the partial snapshot of the sink away.
func (s *fullSink) DiscardSnapshot() error { return nil }

func (s *fullSink) CommitSnapshot(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits++
	return nil
}

// copies returns the number of the snapshots the sink installed.
func (s *fullSink) copies() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commits
}

// startFullPeer opens a peer that only wants a copy of the database.
func startFullPeer(t *testing.T, cfg Config, peerID string, sink *fullSink, addr string) func() {
	t.Helper()
	pcfg := cfg.Protocol
	pcfg.PeerID = peerID
	pcfg.Mode = protocol.ModeFull
	pcfg.RefreshInterval = 200 * time.Millisecond
	p, err := protocol.NewPeer(pcfg, sink)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = p.Run(ctx, addr) }()
	return cancel
}

// TestTheFullPeerDoesNotStartTheCapture checks that a runtime that only has
// full peers captures nothing.
//
// The peers of the full mode do not consume the increments of the stream:
// there is nothing to capture for them and the driver may write the frames
// of the log back into the database.
func TestTheFullPeerDoesNotStartTheCapture(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	p, addr := startPeerAt(t, cfg)
	sink := &fullSink{}
	stop := startFullPeer(t, cfg, "full-1", sink, addr)
	defer stop()

	if !waitFor(t, func() bool { return sink.copies() > 0 }) {
		t.Fatal("the peer did not take a copy of the database")
	}
	// The runtime does not capture: nobody consumes the stream.
	st := p.Stats()
	if st.Capturing {
		t.Error("the runtime captures for a full peer")
	}
	if st.CapturedSeq != 0 {
		t.Errorf("the runtime captured %d transactions, want none", st.CapturedSeq)
	}
	if names := segmentFiles(t, cfg.Spool.Root); len(names) > 0 {
		t.Errorf("the spool holds the segments %v, want none", names)
	}
}

// TestTheFullPeerIsNotWrittenIntoTheSpool checks that the acknowledgement of
// a full peer does not make the runtime a runtime that had a peer.
//
// The runtime starts again on the same spool: it waits for a peer and it
// captures nothing.
func TestTheFullPeerIsNotWrittenIntoTheSpool(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	sink := &fullSink{}
	stop := startFullPeer(t, cfg, "full-1", sink, addr)
	defer stop()

	if !waitFor(t, func() bool { return sink.copies() > 0 }) {
		t.Fatal("the peer did not take a copy of the database")
	}
	// The collection of the segments runs a few times.
	time.Sleep(300 * time.Millisecond)
	if names := peerFiles(t, cfg.Spool.Root); len(names) > 0 {
		t.Errorf("the spool holds the acknowledgements %v, want none", names)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := reopenRuntime(t, cfg)
	if again.Stats().Capturing {
		t.Error("the runtime captures after the restart")
	}
}

// TestTheRuntimeReportsTheModeOfThePeer checks that the statistics tell the
// mode every peer joined in.
func TestTheRuntimeReportsTheModeOfThePeer(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	sink := &fullSink{}
	stop := startFullPeer(t, cfg, "full-1", sink, addr)
	defer stop()

	if !waitFor(t, func() bool {
		st, ok := peerOf(p.Stats(), "full-1")
		return ok && st.Mode == "full"
	}) {
		st, ok := peerOf(p.Stats(), "full-1")
		if !ok {
			t.Fatal("the runtime does not know the peer")
		}
		t.Errorf("the mode of the peer is %q, want full", st.Mode)
	}
}

// segmentFiles returns the names of the segments of the spool.
func segmentFiles(t *testing.T, root string) []string {
	t.Helper()
	dir := filepath.Join(root, testDatabaseID, "segments")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read the segments directory: %v", err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".seg") {
			names = append(names, e.Name())
		}
	}
	return names
}

// peerFiles returns the names of the acknowledgements of the peers of the
// spool.
func peerFiles(t *testing.T, root string) []string {
	t.Helper()
	dir := filepath.Join(root, testDatabaseID, "peers")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read the peers directory: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}
