package source

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestTheRuntimeCapturesNothingWhenNoPeerConnected checks that the runtime
// captures nothing when no peer ever connected.
//
// The stream of the segments has no baseline: the runtime captures nothing and
// the driver writes the frames of the log back on its own.
func TestTheRuntimeCapturesNothingWhenNoPeerConnected(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p := startRuntime(t, cfg)
	if p.Stats().Capturing {
		t.Error("the runtime captures without a baseline")
	}
	// The runtime produces nothing: the spool holds no segment and the
	// directory of the snapshots holds no file.
	if names := segmentFiles(t, cfg.Spool.Root); len(names) > 0 {
		t.Errorf("the spool holds the segments %v, want none", names)
	}
	if n := snapshotFiles(t, cfg.SnapshotDir); n != 0 {
		t.Errorf("the directory of the snapshots holds %d files, want none", n)
	}
	// The runtime starts again on the same spool: it still waits for a peer.
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := reopenRuntime(t, cfg)
	if again.Stats().Capturing {
		t.Error("the runtime captures after the restart")
	}
}

// TestTheRuntimeCapturesWhenAPeerTakesItsBaseline checks that the capture
// starts when the first peer takes its baseline.
//
// The stream of the segments starts over: the epoch is raised and a peer that
// holds an old baseline has to take a new one.
func TestTheRuntimeCapturesWhenAPeerTakesItsBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch
	if p.Stats().Capturing {
		t.Fatal("the runtime captures without a baseline")
	}

	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return p.Stats().Capturing }) {
		t.Fatalf("the runtime does not capture after the baseline: %+v", p.Stats())
	}
	// The transactions that follow the baseline enter the stream.
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want more than 0", p.Stats().CapturedSeq)
	}
	// The peer belongs to the new stream: it did not need a resync.
	if got := p.Stats().Resyncs; got != 0 {
		t.Errorf("the runtime asked for %d resyncs, want none", got)
	}

	// A second peer joins the stream that is there: the epoch does not move.
	startTestPeer(t, cfg, "peer-2", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return len(p.Stats().Peers) == 2 }) {
		t.Fatalf("the runtime knows %d peers, want 2", len(p.Stats().Peers))
	}
	if got := p.Stats().Spool.Epoch; got != epoch {
		t.Errorf("the epoch of the stream is %d, want %d", got, epoch)
	}
}

// TestTheRuntimeKeepsCapturingAfterItsPeerWentAway checks that the runtime
// does not stop the capture when its peer went away.
//
// The capture is one way: a runtime that had a peer captures for ever.
func TestTheRuntimeKeepsCapturingAfterItsPeerWentAway(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch
	stop, _ := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return p.Stats().Capturing }) {
		t.Fatal("the runtime does not capture after the baseline")
	}
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want more than 0", p.Stats().CapturedSeq)
	}

	// The peer goes away.
	stop()
	captured := p.Stats().CapturedSeq
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > captured }) {
		t.Errorf("the runtime captured %d transactions, want more than %d", p.Stats().CapturedSeq, captured)
	}
	if !p.Stats().Capturing {
		t.Error("the runtime stopped the capture when its peer went away")
	}
}

// TestTheRuntimeResetsTheStreamThatIsNotAlive checks that the runtime resets
// the stream of the segments when it opens a stream that is not alive.
//
// The epoch is raised: a peer that holds the baseline of the old stream gets a
// resync instead of waiting for increments that never come.
func TestTheRuntimeResetsTheStreamThatIsNotAlive(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p := startRuntime(t, cfg)
	epoch := p.Stats().Spool.Epoch

	// The runtime starts again on the same spool: the stream is still not
	// alive and the epoch is raised once more.
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := reopenRuntime(t, cfg)
	if got := again.Stats().Spool.Epoch; got <= epoch {
		t.Errorf("the epoch of the stream is %d, want more than %d", got, epoch)
	}
	if again.Stats().Capturing {
		t.Error("the runtime captures without a baseline")
	}
}

// TestThePeerThatHoldsAnOldBaselineGetsAResync checks that a peer that holds
// the baseline of a stream that was reset gets a resync.
//
// The peer waits for increments that never come otherwise: the stream of the
// source starts over.
func TestThePeerThatHoldsAnOldBaselineGetsAResync(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch

	// The stream is reset: the epoch is raised.
	if err := p.breakStream(context.Background(), errStreamBroken); err != nil {
		t.Fatalf("breakStream: %v", err)
	}
	if got := p.Stats().Spool.Epoch; got != epoch+1 {
		t.Fatalf("the epoch of the stream is %d, want %d", got, epoch+1)
	}

	// The peer that holds the baseline of the old stream is told that it needs
	// a new one.
	_, errCh := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64, baselineTaken: true}, addr)
	select {
	case err := <-errCh:
		if !errors.Is(err, protocol.ErrResyncRequired) {
			t.Fatalf("the peer ended with %v, want %v", err, protocol.ErrResyncRequired)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the peer did not hear that it needs a new baseline")
	}
}

// TestTheRuntimeBreaksTheStreamWithoutWritingABaseline checks that the runtime
// does not write the file of a baseline when the stream of the segments
// breaks.
//
// The peers ask for a baseline when they need one: the file is written then.
// A directory of the snapshots that cannot be written does not stop the
// runtime from breaking the stream.
func TestTheRuntimeBreaksTheStreamWithoutWritingABaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	// The transfer keeps the file of the baseline for the resumption
	// window: the directory holds it while the peer may come back.
	if !waitFor(t, func() bool { return snapshotFiles(t, cfg.SnapshotDir) == 1 }) {
		t.Fatal("the runtime holds no file of the baseline")
	}
	// The directory of the snapshots cannot be written.
	if err := os.Chmod(cfg.SnapshotDir, 0o555); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(cfg.SnapshotDir, 0o755) })

	// The stream of the segments breaks.
	p.handleRoundError(context.Background(), driver.ErrSnapshotRequired)

	st := p.Stats()
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if st.SnapshotReason == "" {
		t.Error("the runtime does not explain why the stream is broken")
	}
	if st.LastError != "" {
		t.Errorf("the runtime reports the failure %q, want none", st.LastError)
	}
	if n := snapshotFiles(t, cfg.SnapshotDir); n != 1 {
		t.Errorf("the directory of the snapshots holds %d files, want the one of the baseline", n)
	}
}

// TestTheRuntimeWritesTheBaselineOfTheStream checks that the runtime writes
// the file of a baseline when a peer asks for one.
//
// The file holds the state of the primary database: the peer installs it and
// continues from there.
func TestTheRuntimeWritesTheBaselineOfTheStream(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, path := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	_, addr := startPeerAt(t, cfg)
	stop := watchSnapshots(t, cfg.SnapshotDir)
	sink := newBaselineSink()
	startTestPeer(t, cfg, "peer-1", sink, addr)
	<-sink.begun
	sink.releaseBaseline()
	if !waitFor(t, sink.hasBaseline) {
		t.Fatal("the peer did not take the baseline")
	}
	seen, _ := stop()

	// The runtime wrote the file of the baseline.
	if seen == 0 {
		t.Error("the runtime wrote no file of the baseline")
	}
	// The baseline holds the rows of the primary database.
	baseline := filepath.Join(dir, "baseline.db")
	if err := os.WriteFile(baseline, sink.baseline(), 0o644); err != nil {
		t.Fatalf("write the baseline: %v", err)
	}
	want := rowCount(t, path)
	if got := rowCount(t, baseline); got != want {
		t.Errorf("the baseline holds %d rows, want %d", got, want)
	}
}

// TestThePeerOfTheStreamGetsAFreshBaseline checks that the peer of the stream
// does not get the copy of a full peer.
//
// A full peer wants the database as it is now: its copy is not the baseline
// of the stream. The database may have changed since the copy was written and
// the stream does not cover the changes in between.
func TestThePeerOfTheStreamGetsAFreshBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, path := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	// The full peer takes a copy of the database: the copy is on its way.
	full := &fullSink{begun: make(chan struct{}), release: make(chan struct{})}
	startFullPeer(t, cfg, "full-1", full, addr)
	<-full.begun
	// The database changed after the copy was taken.
	insert(t, d, "b")

	// The peer of the stream gets a baseline that holds the change.
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startTestPeer(t, cfg, "peer-1", sink, addr)
	if !waitFor(t, sink.hasBaseline) {
		t.Fatal("the peer did not take the baseline")
	}
	baseline := filepath.Join(dir, "baseline.db")
	if err := os.WriteFile(baseline, sink.baseline(), 0o644); err != nil {
		t.Fatalf("write the baseline: %v", err)
	}
	want := rowCount(t, path)
	if got := rowCount(t, baseline); got != want {
		t.Errorf("the baseline holds %d rows, want %d", got, want)
	}
}

// TestTheRuntimeCapturesWhileThePeerReadsTheBaseline checks that the capture
// starts before the baseline reached the peer.
//
// The stream grows while the peer reads the file of the baseline: the
// transactions that follow the baseline enter the stream.
func TestTheRuntimeCapturesWhileThePeerReadsTheBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	sink := newBaselineSink()
	startTestPeer(t, cfg, "peer-1", sink, addr)
	<-sink.begun

	// The capture runs while the peer reads the file of the baseline.
	if !src.Stats().Capturing {
		t.Fatal("the runtime does not capture while the peer reads the baseline")
	}
	insert(t, d, "b")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Error("the runtime did not capture the transaction that follows the baseline")
	}
	sink.releaseBaseline()
}

// TestTheStreamHoldsOneBaseline checks that the peers that ask for a baseline
// share the file of it.
//
// The stream of the segments holds one baseline: the file of it is written
// once and it is removed when the last peer that reads it is done.
func TestTheStreamHoldsOneBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, path := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	_, addr := startPeerAt(t, cfg)
	stop := watchSnapshots(t, cfg.SnapshotDir)
	first := newBaselineSink()
	second := newBaselineSink()
	startTestPeer(t, cfg, "peer-1", first, addr)
	<-first.begun
	startTestPeer(t, cfg, "peer-2", second, addr)
	<-second.begun
	first.releaseBaseline()
	second.releaseBaseline()
	for _, sink := range []*baselineSink{first, second} {
		if !waitFor(t, sink.hasBaseline) {
			t.Fatal("the peer did not take the baseline")
		}
	}
	seen, max := stop()

	// The stream holds one baseline: the directory never holds two files.
	if seen == 0 {
		t.Error("the runtime wrote no file of the baseline")
	}
	if max > 1 {
		t.Errorf("the directory of the snapshots held %d files, want one", max)
	}
	// The baseline holds the rows of the primary database.
	for _, sink := range []*baselineSink{first, second} {
		baseline := filepath.Join(dir, "baseline.db")
		if err := os.WriteFile(baseline, sink.baseline(), 0o644); err != nil {
			t.Fatalf("write the baseline: %v", err)
		}
		want := rowCount(t, path)
		if got := rowCount(t, baseline); got != want {
			t.Errorf("the baseline holds %d rows, want %d", got, want)
		}
	}

	// The transfers keep the file of the baseline for the resumption
	// window: the directory holds the one file until the window is over.
	if n := snapshotFiles(t, cfg.SnapshotDir); n != 1 {
		t.Errorf("the directory of the snapshots holds %d files, want the one of the baseline", n)
	}
}

// watchSnapshots watches the directory of the snapshots.
//
// The returned function stops the watcher and tells how often it saw a file
// and how many files were in the directory at the same time.
func watchSnapshots(t *testing.T, dir string) func() (seen, max int) {
	t.Helper()
	var mu sync.Mutex
	seen, max := 0, 0
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				continue
			}
			n := 0
			for _, e := range entries {
				if filepath.Ext(e.Name()) == ".db" {
					n++
				}
			}
			mu.Lock()
			if n > 0 {
				seen++
			}
			if n > max {
				max = n
			}
			mu.Unlock()
		}
	}()
	var once sync.Once
	stop := func() (int, int) {
		once.Do(func() { close(done) })
		mu.Lock()
		defer mu.Unlock()
		return seen, max
	}
	t.Cleanup(func() { stop() })
	return stop
}

// TestTheRuntimeRemovesTheFileOfTheBaselineWhenItCloses checks that the disk
// holds no file of the baseline when the runtime closes.
func TestTheRuntimeRemovesTheFileOfTheBaselineWhenItCloses(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	stop := watchSnapshots(t, cfg.SnapshotDir)
	sink := newBaselineSink()
	startTestPeer(t, cfg, "peer-1", sink, addr)
	<-sink.begun
	if seen, _ := stop(); seen == 0 {
		t.Fatal("the runtime wrote no file of the baseline")
	}

	// The runtime closes: the file of the baseline is gone.
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := snapshotFiles(t, cfg.SnapshotDir); n != 0 {
		t.Errorf("the directory of the snapshots holds %d files, want none", n)
	}
	sink.releaseBaseline()
}

// baselineSink is a sink that takes the baseline of the stream and holds it
// back.
//
// The file of the baseline stays on the disk while the peer reads it: the
// test looks at the directory of the snapshots.
type baselineSink struct {
	peerSink
	// begun is closed when the sink takes the baseline.
	begun chan struct{}
	// release is closed when the test lets the baseline through.
	release chan struct{}
	once    sync.Once
	onceRel sync.Once
}

// newBaselineSink returns a sink that holds the baseline back.
func newBaselineSink() *baselineSink {
	return &baselineSink{
		peerSink: peerSink{limit: math.MaxUint64},
		begun:    make(chan struct{}),
		release:  make(chan struct{}),
	}
}

// NeedsSnapshot reports that the sink has no baseline yet.
func (s *baselineSink) NeedsSnapshot() bool {
	return true
}

// BeginSnapshot starts the installation of the baseline.
func (s *baselineSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	s.once.Do(func() { close(s.begun) })
	writer, err := s.peerSink.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		return nil, err
	}
	return &heldWriter{release: s.release, writer: writer}, nil
}

// releaseBaseline lets the baseline through to the peer.
func (s *baselineSink) releaseBaseline() {
	s.onceRel.Do(func() { close(s.release) })
}

// heldWriter is the writer of a baseline that the test holds back.
type heldWriter struct {
	release chan struct{}
	writer  protocol.SnapshotWriter
}

// WriteAt writes the bytes of the baseline when the test lets them through.
//
// A writer without a release channel writes them right away.
func (w *heldWriter) WriteAt(p []byte, off int64) (int, error) {
	if w.release != nil {
		<-w.release
	}
	return w.writer.WriteAt(p, off)
}

// Received returns the number of bytes every lane holds.
func (w *heldWriter) Received() []uint64 {
	return w.writer.Received()
}

// discardSnapshotWriter is a writer that drops the bytes of a snapshot.
type discardSnapshotWriter struct {
	lanes int
}

// WriteAt drops the bytes of a snapshot.
func (discardSnapshotWriter) WriteAt(p []byte, off int64) (int, error) { return len(p), nil }

// Received returns the empty prefixes of the lanes of the snapshot.
func (w discardSnapshotWriter) Received() []uint64 { return make([]uint64, w.lanes) }

// snapshotFiles returns the number of the files of the snapshots in a
// directory.
func snapshotFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the directory of the snapshots: %v", err)
	}
	n := 0
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".db" {
			n++
		}
	}
	return n
}

// reopenRuntime opens the runtime again on the same spool.
func reopenRuntime(t *testing.T, cfg Config) *Peer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}
