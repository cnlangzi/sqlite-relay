package source

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// disabledPeersOnDisk reads the disabled peers file of the runtime.
func disabledPeersOnDisk(t *testing.T, cfg Config) []string {
	t.Helper()
	b, err := os.ReadFile(disabledPeersPathOf(cfg))
	if err != nil {
		t.Fatalf("read the disabled peers: %v", err)
	}
	var state disabledPeersState
	if err := json.Unmarshal(b, &state); err != nil {
		t.Fatalf("parse the disabled peers: %v", err)
	}
	return state.Disabled
}

// waitPeerRefused waits until the peer sees the refusal of the source.
func waitPeerRefused(t *testing.T, cfg Config, addr, peerID, reason string) {
	t.Helper()
	pcfg := cfg.Protocol
	pcfg.PeerID = peerID
	peer, err := protocol.NewPeer(pcfg, &testSink{})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = peer.Run(ctx, addr)
	}()
	defer func() {
		cancel()
		<-done
	}()
	if !waitForIn(t, 10*time.Second, func() bool {
		err := peer.LastError()
		return err != nil && strings.Contains(err.Error(), reason)
	}) {
		t.Fatalf("the peer did not see %q: %v", reason, peer.LastError())
	}
}

// TestTheRuntimeDisablesAndEnablesAPeer checks that a disabled peer is refused
// and that the other peers keep their stream without a new baseline.
func TestTheRuntimeDisablesAndEnablesAPeer(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	healthy := &peerSink{epoch: epoch, limit: math.MaxUint64}
	laggard := &peerSink{epoch: epoch, limit: 1}
	startBaselinePeer(t, cfg, "peer-1", healthy, addr)
	startBaselinePeer(t, cfg, "peer-2", laggard, addr)
	insert(t, d, "a")
	insert(t, d, "b")

	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok1 := peerOf(st, "peer-1")
		two, ok2 := peerOf(st, "peer-2")
		return ok1 && ok2 && st.CapturedSeq >= 2 && one.AppliedSeq == st.CapturedSeq && two.AppliedSeq == 1
	}) {
		t.Fatalf("the peers did not apply the stream: %+v", src.Stats().Peers)
	}
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		if err != nil {
			return false
		}
		for _, a := range acks {
			if a.ID == "peer-2" && a.Seq == 1 {
				return true
			}
		}
		return false
	}) {
		t.Fatal("the spool does not know the acknowledgement of the lagging peer")
	}

	if err := src.DisablePeer(context.Background(), "peer-2"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if got := streamEpoch(src); got != epoch {
		t.Errorf("the epoch is %d after the disable, want %d", got, epoch)
	}
	st := src.Stats()
	if !slices.Equal(st.DisabledPeers, []string{"peer-2"}) {
		t.Errorf("the disabled peers are %v, want peer-2", st.DisabledPeers)
	}
	two, ok := peerOf(st, "peer-2")
	if !ok || !two.Disabled {
		t.Errorf("the statistics do not report the disabled peer: %+v", st.Peers)
	}
	one, ok := peerOf(st, "peer-1")
	if !ok || !one.Connected {
		t.Errorf("the healthy peer is not on the line: %+v", st.Peers)
	}
	if one.LastAck.IsZero() || !st.LastAck.Equal(one.LastAck) {
		t.Errorf("the runtime counts the disabled peer in its lag: last ack %v, peer %v", st.LastAck, one.LastAck)
	}
	// The healthy peer holds its threshold now: the segments are collected.
	if !waitFor(t, func() bool {
		st := src.Stats()
		return st.PeerSeq >= 2 && st.Spool.Segments == 0
	}) {
		t.Fatalf("the threshold still follows the disabled peer: %+v", src.Stats())
	}
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-2")
		return ok && !peer.Connected
	}) {
		t.Errorf("the disabled peer is still on the line: %+v", src.Stats().Peers)
	}

	// The healthy peer keeps receiving the stream and does not take a new
	// baseline.
	insert(t, d, "c")
	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok := peerOf(st, "peer-1")
		return ok && one.AppliedSeq == st.CapturedSeq && st.CapturedSeq >= 3
	}) {
		t.Fatalf("the healthy peer did not apply the stream: %+v", src.Stats().Peers)
	}
	if healthy.commits != 1 {
		t.Errorf("the healthy peer took %d baselines, want 1", healthy.commits)
	}

	// The peer that is refused sees the reason of the source.
	waitPeerRefused(t, cfg, addr, "peer-2", "disabled")

	// The enabled peer is served again and takes a new baseline.
	if err := src.EnablePeer(context.Background(), "peer-2"); err != nil {
		t.Fatalf("EnablePeer: %v", err)
	}
	if got := src.Stats().DisabledPeers; len(got) != 0 {
		t.Errorf("the disabled peers are %v after the enable, want none", got)
	}
	if two, ok := peerOf(src.Stats(), "peer-2"); ok && two.Disabled {
		t.Error("the statistics still report the enabled peer as disabled")
	}
	again := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-2", again, addr)
	if !waitFor(t, func() bool { return again.commits >= 1 }) {
		t.Fatal("the enabled peer did not take a baseline")
	}
	insert(t, d, "d")
	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok := peerOf(st, "peer-1")
		return ok && one.AppliedSeq == st.CapturedSeq && st.CapturedSeq >= 4
	}) {
		t.Fatalf("the stream did not resume after the enable: %+v", src.Stats().Peers)
	}
}

// TestDisablePeerRejectsInvalidStateAndKeepsStateOnWriteFailure checks the
// validation of the peer name, the cancelled operations and the persistence
// failure of the disable and the enable.
func TestDisablePeerRejectsInvalidStateAndKeepsStateOnWriteFailure(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	src, _ := startPeerAt(t, cfg)

	invalid := []string{"", ".", "..", "peer/1", `peer\1`, strings.Repeat("x", protocol.MaxPeerIDLen+1)}
	for _, id := range invalid {
		if err := src.DisablePeer(context.Background(), id); err == nil {
			t.Errorf("DisablePeer(%q) succeeded, want an error", id)
		}
		if err := src.EnablePeer(context.Background(), id); err == nil {
			t.Errorf("EnablePeer(%q) succeeded, want an error", id)
		}
	}
	if got := src.Stats().DisabledPeers; len(got) != 0 {
		t.Errorf("the disabled peers are %v after the invalid names, want none", got)
	}
	if _, err := os.Stat(src.disabledPeersPath()); !os.IsNotExist(err) {
		t.Errorf("the invalid names wrote the disabled peers file: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := src.DisablePeer(ctx, "peer-1"); err == nil {
		t.Error("DisablePeer with a cancelled context succeeded")
	}
	if err := src.EnablePeer(context.Background(), "peer-1"); err != nil {
		t.Errorf("EnablePeer of an enabled peer failed: %v", err)
	}
	if _, err := os.Stat(src.disabledPeersPath()); !os.IsNotExist(err) {
		t.Errorf("the enable of an enabled peer wrote the disabled peers file: %v", err)
	}

	// The directory of the database of the spool is read-only: the disable
	// cannot be persisted and the state does not change.
	spoolDir := filepath.Join(cfg.Spool.Root, testDatabaseID)
	setReadOnly(t, spoolDir, true)
	err := src.DisablePeer(context.Background(), "peer-1")
	setReadOnly(t, spoolDir, false)
	if err == nil {
		t.Fatal("the disable did not report the failure of the write")
	}
	if got := src.Stats().DisabledPeers; len(got) != 0 {
		t.Errorf("the disabled peers are %v after the failed write, want none", got)
	}

	if err := src.DisablePeer(context.Background(), "peer-1"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if got := disabledPeersOnDisk(t, cfg); !slices.Equal(got, []string{"peer-1"}) {
		t.Errorf("the disabled peers on the disk are %v, want peer-1", got)
	}
	// A second disable does not rewrite the file.
	before, err := os.ReadFile(src.disabledPeersPath())
	if err != nil {
		t.Fatalf("read the disabled peers: %v", err)
	}
	if err := src.DisablePeer(context.Background(), "peer-1"); err != nil {
		t.Fatalf("the second DisablePeer failed: %v", err)
	}
	after, err := os.ReadFile(src.disabledPeersPath())
	if err != nil {
		t.Fatalf("read the disabled peers: %v", err)
	}
	if string(before) != string(after) {
		t.Errorf("the second disable rewrote the file: %q, want %q", after, before)
	}

	// The enable cannot be persisted either: the peer stays disabled.
	setReadOnly(t, spoolDir, true)
	err = src.EnablePeer(context.Background(), "peer-1")
	setReadOnly(t, spoolDir, false)
	if err == nil {
		t.Fatal("the enable did not report the failure of the write")
	}
	if got := src.Stats().DisabledPeers; !slices.Equal(got, []string{"peer-1"}) {
		t.Errorf("the disabled peers are %v after the failed enable, want peer-1", got)
	}
	if err := src.EnablePeer(context.Background(), "peer-1"); err != nil {
		t.Fatalf("EnablePeer: %v", err)
	}
	if got := disabledPeersOnDisk(t, cfg); len(got) != 0 {
		t.Errorf("the disabled peers on the disk are %v after the enable, want none", got)
	}

	src.Close()
	if err := src.DisablePeer(context.Background(), "peer-1"); err == nil {
		t.Error("the closed runtime disabled a peer")
	}
}

// TestTheDisabledPeersFileMissingOrCorrupt checks that a missing file enables
// every peer and that a corrupt file is reported without blocking the peers.
func TestTheDisabledPeersFileMissingOrCorrupt(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	first, _ := startPeerAt(t, cfg)
	if st := first.Stats(); st.LastError != "" || len(st.DisabledPeers) != 0 {
		t.Fatalf("the runtime without the file reports %+v", st)
	}
	first.Close()

	path := disabledPeersPathOf(cfg)
	if err := os.WriteFile(path, []byte(`{"disabled": [`), 0o644); err != nil {
		t.Fatalf("write the disabled peers: %v", err)
	}
	second, addr := startPeerAt(t, cfg)
	st := second.Stats()
	if st.LastError == "" || !strings.Contains(st.LastError, "disabled peers") {
		t.Errorf("the runtime does not report the corrupt file: %q", st.LastError)
	}
	if len(st.DisabledPeers) != 0 {
		t.Errorf("the disabled peers are %v, want every peer enabled", st.DisabledPeers)
	}
	// Every peer is served.
	sink := &peerSink{epoch: streamEpoch(second), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
	// The handshake does not hide the failure of the file.
	if st := second.Stats(); !strings.Contains(st.LastError, "disabled peers") {
		t.Errorf("the runtime does not keep the failure of the file after the handshake: %q", st.LastError)
	}
	// A successful write repairs the file and ends the failure.
	if err := second.DisablePeer(context.Background(), "peer-2"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if st := second.Stats(); st.LastError != "" {
		t.Errorf("the runtime still reports the failure after the write: %q", st.LastError)
	}
}

// TestAPreDisabledPeerDoesNotCollectTheStreamBeforeAnyPeerAcks checks that a
// peer that is disabled and never connected does not collect the stream of the
// peers that are about to take their baseline.
func TestAPreDisabledPeerDoesNotCollectTheStreamBeforeAnyPeerAcks(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	first, addr := startPeerAt(t, cfg)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(first), limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return first.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime did not capture the stream: %+v", first.Stats())
	}
	first.Close()

	// The runtime restarts with no acknowledgement in the spool and a peer
	// that never connected disabled. The stream is kept for the peers that
	// connect.
	peerDir := filepath.Join(cfg.Spool.Root, testDatabaseID, "peers")
	entries, err := os.ReadDir(peerDir)
	if err != nil {
		t.Fatalf("read the peers: %v", err)
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(peerDir, entry.Name())); err != nil {
			t.Fatalf("remove the acknowledgement: %v", err)
		}
	}
	b, err := json.Marshal(disabledPeersState{Disabled: []string{"peer-9"}})
	if err != nil {
		t.Fatalf("encode the disabled peers: %v", err)
	}
	if err := os.WriteFile(disabledPeersPathOf(cfg), b, 0o644); err != nil {
		t.Fatalf("write the disabled peers: %v", err)
	}

	again, _ := startPeerAt(t, cfg)
	st := again.Stats()
	if st.Spool.DurableSeq == 0 {
		t.Fatalf("the stream holds no durable increment: %+v", st)
	}
	if st.PeerSeq != 0 {
		t.Errorf("the threshold with no acknowledged peer is %d, want 0", st.PeerSeq)
	}
}

// TestDisablePeerEndsTheSnapshotDownloadAndDropsTheTransfer checks that the
// disable ends every lane of a snapshot download and releases the file of the
// snapshot, and that the snapshot provider refuses the disabled peer.
func TestDisablePeerEndsTheSnapshotDownloadAndDropsTheTransfer(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	src, addr := startPeerAt(t, cfg)

	sink := &slowSink{peerSink: peerSink{limit: math.MaxUint64}, begun: make(chan struct{}), release: make(chan struct{})}
	defer close(sink.release)
	startTestPeer(t, cfg, "peer-2", sink, addr)
	if !waitFor(t, func() bool {
		select {
		case <-sink.begun:
			return true
		default:
			return false
		}
	}) {
		t.Fatal("the peer did not start the snapshot")
	}
	if !waitFor(t, func() bool {
		n := 0
		for _, sess := range src.proto.SnapshotSessions() {
			if sess.PeerID == "peer-2" {
				n++
			}
		}
		return n == 8
	}) {
		t.Fatalf("the snapshot download does not use the lanes: %+v", src.proto.SnapshotSessions())
	}
	if n := snapshotFiles(t, cfg.SnapshotDir); n != 1 {
		t.Fatalf("the snapshot directory holds %d files, want 1", n)
	}

	if err := src.DisablePeer(context.Background(), "peer-2"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if !waitFor(t, func() bool {
		for _, sess := range src.proto.SnapshotSessions() {
			if sess.PeerID == "peer-2" {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the sessions of the disabled peer still run: %+v", src.proto.SnapshotSessions())
	}
	if !waitFor(t, func() bool { return snapshotFiles(t, cfg.SnapshotDir) == 0 }) {
		t.Errorf("the snapshot file is not released: %d files", snapshotFiles(t, cfg.SnapshotDir))
	}
	if progress := src.proto.SnapshotProgress("peer-2"); progress.Total != 0 || progress.Received != 0 {
		t.Errorf("the disabled peer still holds a snapshot transfer: %+v", progress)
	}

	provider := &snapshotProvider{p: src}
	for _, mode := range []protocol.Mode{protocol.ModeIncremental, protocol.ModeFull} {
		ctx := protocol.WithSnapshotPeer(protocol.WithSnapshotMode(context.Background(), mode), "peer-2")
		if _, _, err := provider.Snapshot(ctx); !errors.Is(err, errPeerDisabled) {
			t.Errorf("the %s snapshot provider returned %v, want %v", mode, err, errPeerDisabled)
		}
	}
}

// TestDisablePeerPersistsAcrossResetAndRestart checks that the disabled peers
// survive the reset of the stream and a restart of the runtime.
func TestDisablePeerPersistsAcrossResetAndRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := pauseConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	if err := src.DisablePeer(context.Background(), "peer-9"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if got := src.Stats().DisabledPeers; !slices.Equal(got, []string{"peer-9"}) {
		t.Errorf("the disabled peers are %v, want peer-9", got)
	}
	if err := src.sp.Reset(context.Background(), src.sp.Epoch()+1); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if got := src.Stats().DisabledPeers; !slices.Equal(got, []string{"peer-9"}) {
		t.Errorf("the disabled peers are %v after the reset, want peer-9", got)
	}
	src.Close()

	again, addr := startPeerAt(t, cfg)
	if got := again.Stats().DisabledPeers; !slices.Equal(got, []string{"peer-9"}) {
		t.Errorf("the disabled peers are %v after the restart, want peer-9", got)
	}
	if got := disabledPeersOnDisk(t, cfg); !slices.Equal(got, []string{"peer-9"}) {
		t.Errorf("the disabled peers on the disk are %v, want peer-9", got)
	}
	waitPeerRefused(t, cfg, addr, "peer-9", "disabled")

	// The enabled peers are served.
	sink := &peerSink{epoch: streamEpoch(again), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
}

// TestTheOpenExcludesTheDisabledPeerFromTheThreshold checks that the first
// threshold of the collection after a restart ignores the disabled peer.
func TestTheOpenExcludesTheDisabledPeerFromTheThreshold(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Spool.Retention = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	healthy := &peerSink{epoch: epoch, limit: math.MaxUint64}
	lagging := &peerSink{epoch: epoch}
	stopHealthy, _ := startBaselinePeer(t, cfg, "peer-1", healthy, addr)
	stopLagging, _ := startBaselinePeer(t, cfg, "peer-2", lagging, addr)
	insert(t, d, "a")
	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok := peerOf(st, "peer-1")
		return ok && st.CapturedSeq >= 1 && one.AppliedSeq == st.CapturedSeq
	}) {
		t.Fatalf("the healthy peer did not apply the stream: %+v", src.Stats().Peers)
	}
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) == 2
	}) {
		t.Fatal("the spool does not know both peers")
	}
	stopHealthy()
	stopLagging()

	if err := src.DisablePeer(context.Background(), "peer-2"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	src.Close()

	again, _ := startPeerAt(t, cfg)
	st := again.Stats()
	if !slices.Equal(st.DisabledPeers, []string{"peer-2"}) {
		t.Errorf("the disabled peers are %v after the restart, want peer-2", st.DisabledPeers)
	}
	if st.PeerSeq != 1 {
		t.Errorf("the threshold after the restart is %d, want 1", st.PeerSeq)
	}
	if two, ok := peerOf(st, "peer-2"); !ok || !two.Disabled {
		t.Errorf("the statistics do not report the disabled peer: %+v", st.Peers)
	}
}
