package source

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// pauseConfig returns the configuration of a runtime whose peers come back
// quickly.
//
// The peers of the tests do not wait a minute for the source: the delay
// between two attempts is short.
func pauseConfig(t *testing.T, dir string) Config {
	t.Helper()
	cfg := testConfig(t, dir)
	cfg.Protocol.BackoffMin = 50 * time.Millisecond
	cfg.Protocol.BackoffMax = 200 * time.Millisecond
	return cfg
}

// TestTheRuntimePausesThePeers checks that the runtime stops the relay to the
// peers: it captures nothing, it breaks the stream of the segments and the
// peer that was on the line is not on the line any more.
func TestTheRuntimePausesThePeers(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the transaction")
	}
	before := src.Stats()

	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}

	st := src.Stats()
	if !st.Paused {
		t.Error("the runtime does not report that it is paused")
	}
	if st.Capturing {
		t.Error("the runtime captures while it is paused")
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if !strings.Contains(st.SnapshotReason, "paused") {
		t.Errorf("the reason of the broken stream is %q, want it to name the pause", st.SnapshotReason)
	}
	// The stream of the segments is gone: the epoch is raised, the segments
	// are gone and the acknowledgements of the peers are of no use any more.
	if st.Spool.Epoch <= before.Spool.Epoch {
		t.Errorf("the epoch of the stream is %d after the pause, want more than %d", st.Spool.Epoch, before.Spool.Epoch)
	}
	if st.Spool.Segments != 0 {
		t.Errorf("the spool holds %d segments after the pause, want none", st.Spool.Segments)
	}
	if st.PeerSeq != 0 {
		t.Errorf("the threshold of the collection is %d after the pause, want 0", st.PeerSeq)
	}
	// The peer that was on the line is not on the line any more and it got a
	// resync: the epoch of the stream moved.
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-1")
		return ok && !peer.Connected && src.Stats().Resyncs > before.Resyncs
	}) {
		t.Errorf("the peer is still on the line: %+v", src.Stats().Peers)
	}
}

// TestTheRuntimeRefusesThePeersWhileItIsPaused checks that a peer that
// connects to a paused runtime is refused and that it sees why.
func TestTheRuntimeRefusesThePeersWhileItIsPaused(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}

	bp := startBackup(t, filepath.Join(dir, "backups"), cfg, addr)
	// The peer is refused: the reason of the refusal is part of the error of
	// the connection.
	if !waitFor(t, func() bool {
		err := bp.Stats().LastError
		return err != "" && strings.Contains(err, "paused")
	}) {
		t.Fatalf("the peer did not see why it was refused: %q", bp.Stats().LastError)
	}
	if bp.Stats().Connected {
		t.Errorf("the peer is on the line: %+v", bp.Stats())
	}
}

// TestTheRuntimeProducesNoBaselineWhileItIsPaused checks that a paused
// runtime produces no baseline and that it opens no capture for it.
func TestTheRuntimeProducesNoBaselineWhileItIsPaused(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, _ := startPeerAt(t, cfg)
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}

	provider := &snapshotProvider{inner: src.prod, p: src}
	if _, _, err := provider.Snapshot(context.Background()); err == nil {
		t.Fatal("the runtime produced a baseline while it is paused")
	}
	if src.Stats().Capturing {
		t.Error("the runtime opened the capture while it is paused")
	}
}

// TestThePrimaryDatabaseWorksWhileThePeersArePaused checks that the primary
// database keeps working while the runtime is paused: the runtime captures
// nothing and the driver writes the frames of the log back on its own.
func TestThePrimaryDatabaseWorksWhileThePeersArePaused(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the transaction")
	}
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}
	seq := src.Stats().CapturedSeq

	// The business keeps writing. The driver gives the space of the log back
	// to SQLite: the frames it holds for the consumer do not grow.
	for i := range 20 {
		insert(t, d, fmt.Sprintf("row-%d", i))
		time.Sleep(30 * time.Millisecond)
	}
	if !waitFor(t, func() bool { return src.Stats().Driver.Checkpoint.Checkpointed > 0 }) {
		t.Errorf("the driver wrote no frame of the log back: %+v", src.Stats().Driver.Checkpoint)
	}
	// The runtime captures nothing: the log is of no use to anybody.
	if got := src.Stats().CapturedSeq; got != seq {
		t.Errorf("the runtime captured %d transactions while it is paused, want %d", got, seq)
	}
	if got := src.Stats().Driver.WALUnackedBytes; got > 16*4096 {
		t.Errorf("the driver holds %d bytes of the log for the consumer, want few", got)
	}
}

// TestTheRuntimeResumesThePeers checks that the runtime lets the peers
// connect again and that the capture stays closed until a peer took a
// baseline.
func TestTheRuntimeResumesThePeers(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, _ := startPeerAt(t, cfg)
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}
	if !src.Stats().Paused {
		t.Fatal("the runtime is not paused")
	}

	if err := src.ResumePeers(context.Background()); err != nil {
		t.Fatalf("ResumePeers: %v", err)
	}
	if src.Stats().Paused {
		t.Error("the runtime is still paused after the resume")
	}
	// The stream of the segments has no baseline: the capture stays closed.
	if src.Stats().Capturing {
		t.Error("the runtime captures before a peer took a baseline")
	}

	// A resume of a runtime that is not paused does nothing.
	if err := src.ResumePeers(context.Background()); err != nil {
		t.Fatalf("ResumePeers: %v", err)
	}
	if src.Stats().Paused {
		t.Error("the runtime is paused after the resume of a runtime that was not paused")
	}
}

// TestTheRuntimePausesThePeersTwice checks that a pause of a paused runtime
// breaks the stream again and reports no error.
func TestTheRuntimePausesThePeersTwice(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the transaction")
	}
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}
	epoch = src.Stats().Spool.Epoch

	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("the second PausePeers failed: %v", err)
	}
	if !src.Stats().Paused {
		t.Error("the runtime is not paused after the second pause")
	}
	if got := src.Stats().Spool.Epoch; got <= epoch {
		t.Errorf("the epoch of the stream is %d after the second pause, want more than %d", got, epoch)
	}
}

// TestThePeerComesBackAfterTheResume checks that the peer comes back on its
// own after the resume: it takes a new baseline and it receives the
// transactions that follow it.
func TestThePeerComesBackAfterTheResume(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	// The peer took the baseline of the stream.
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}
	if rows := query(t, backupPath(backups)); len(rows) != 1 || rows[0] != "a" {
		t.Fatalf("the backup holds %v, want the row of the primary database", rows)
	}

	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}
	// The peer is not on the line any more.
	if !waitFor(t, func() bool { return !bp.Stats().Connected }) {
		t.Errorf("the peer is still on the line: %+v", bp.Stats())
	}

	if err := src.ResumePeers(context.Background()); err != nil {
		t.Fatalf("ResumePeers: %v", err)
	}
	// The capture stays closed: the stream of the segments has no baseline.
	if src.Stats().Capturing {
		t.Error("the runtime captures before the peer took a baseline")
	}

	// The peer comes back on its own and takes a new baseline.
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 1 }) {
		t.Fatalf("the backup took %d snapshots, want more than one", bp.Stats().Snapshots)
	}
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Error("the runtime did not open the capture after the peer took a baseline")
	}

	// The transactions that follow the resume reach the peer.
	applied := bp.Stats().AppliedSeq
	insert(t, d, "b")
	if !waitFor(t, func() bool { return bp.Stats().AppliedSeq > applied }) {
		t.Fatalf("the backup applied %d transactions, want more than %d", bp.Stats().AppliedSeq, applied)
	}
	if rows := query(t, backupPath(backups)); len(rows) != 2 {
		t.Fatalf("the backup holds %v, want the rows of the primary database", rows)
	}
}

// TestTheRuntimeHoldsThePauseWhenTheStreamDoesNotBreak checks that a pause
// that could not break the stream holds anyway: the peers are refused and the
// failure is reported.
func TestTheRuntimeHoldsThePauseWhenTheStreamDoesNotBreak(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the transaction")
	}

	// The segments of the spool cannot be removed: the reset of the stream
	// fails.
	segments := filepath.Join(dir, "spool", testDatabaseID, "segments")
	if err := os.Chmod(segments, 0o500); err != nil {
		t.Fatalf("chmod the segments directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(segments, 0o700) })

	if err := src.PausePeers(context.Background()); err == nil {
		t.Fatal("the pause did not report the failure of the reset")
	}
	if !src.Stats().Paused {
		t.Error("the runtime is not paused after a pause that failed")
	}
	if src.Stats().LastError == "" {
		t.Error("the runtime does not report the failure of the reset")
	}
	// The stream of the segments is intact: the peers that are on the line
	// keep receiving it and the capture keeps running.
	if !src.Stats().Capturing {
		t.Error("the runtime stopped the capture although the stream is intact")
	}
}

// TestTheRuntimeRefusesThePauseWhenItIsClosed checks that a runtime that is
// closed reports the failure of a pause and of a resume.
func TestTheRuntimeRefusesThePauseWhenItIsClosed(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, _ := startPeerAt(t, cfg)
	src.Close()

	if err := src.PausePeers(context.Background()); err == nil {
		t.Error("the runtime paused the peers after it was closed")
	}
	if err := src.ResumePeers(context.Background()); err == nil {
		t.Error("the runtime resumed the peers after it was closed")
	}
}

// TestTheRuntimeKeepsTheReasonOfTheHookOnThisSide checks that the reason of
// the refusal of the hook of the caller does not reach the peer.
//
// The peer is told that the source is not ready and nothing more: the reason
// of the refusal stays in the statistics of the runtime.
func TestTheRuntimeKeepsTheReasonOfTheHookOnThisSide(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	cfg.Protocol.OnPeerConnected = func(ctx context.Context, peerID string, mode protocol.Mode) error {
		return errors.New("the spool of /var/lib/relay/spool is not readable")
	}
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	bp := startBackup(t, filepath.Join(dir, "backups"), cfg, addr)

	if !waitFor(t, func() bool { return bp.Stats().LastError != "" }) {
		t.Fatal("the peer did not see the refusal of the source")
	}
	if err := bp.Stats().LastError; strings.Contains(err, "/var/lib/relay/spool") {
		t.Errorf("the peer saw the reason of the refusal: %q", err)
	}
	if !strings.Contains(bp.Stats().LastError, "not ready") {
		t.Errorf("the peer saw %q, want the refusal of the source", bp.Stats().LastError)
	}
	// The operator sees the reason of the refusal.
	if !strings.Contains(src.Stats().LastError, "/var/lib/relay/spool") {
		t.Errorf("the runtime reports %q, want the reason of the refusal", src.Stats().LastError)
	}
}

// TestThePauseDropsTheTransactionsThatDidNotFitIntoTheSpool checks that the
// transactions that did not fit into the spool do not enter the stream that
// the pause starts.
//
// The pending transactions belong to the stream that the pause breaks: they
// are older than the baseline that the peers take and they may not be applied
// over it.
func TestThePauseDropsTheTransactionsThatDidNotFitIntoTheSpool(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	// The capture round runs when the driver reports a commit: the pending
	// transactions wait for the pause.
	cfg.ScanInterval = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer takes the baseline: the capture starts.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The spool is full: the transactions that did not fit into it wait for
	// the space to come back.
	src.setPending([]spool.Tx{testTx(1, 32)}, spool.ErrSpoolFull)

	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("PausePeers: %v", err)
	}
	if src.hasPending() {
		t.Error("the runtime holds the transactions that did not fit into the spool after the pause")
	}
	if err := src.ResumePeers(context.Background()); err != nil {
		t.Fatalf("ResumePeers: %v", err)
	}

	// A peer takes a new baseline: the capture starts again and the
	// transactions that follow the baseline enter the new stream.
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: src.Stats().Spool.Epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the transaction")
	}
	if got := src.Stats().CapturedSeq; got != 1 {
		t.Errorf("the runtime captured %d transactions, want 1: the transactions that did not fit into the spool entered the new stream", got)
	}
}
