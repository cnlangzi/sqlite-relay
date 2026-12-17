package source

import (
	"fmt"
	"testing"
	"time"
)

// TestTheRuntimeCollectsNothingWhenNoPeerConnected checks that the runtime
// collects nothing while no peer ever connected.
//
// The primary database is on its own: the runtime does not read the log, it
// does not write the segments of the spool and it does not acknowledge the
// capture.
func TestTheRuntimeCollectsNothingWhenNoPeerConnected(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p := startRuntime(t, cfg)
	for i := range 10 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	// The runtime waits for a peer: it captures nothing.
	time.Sleep(200 * time.Millisecond)
	st := p.Stats()
	if st.Capturing {
		t.Error("the runtime captures without a peer")
	}
	if st.CapturedSeq != 0 {
		t.Errorf("the runtime captured %d transactions, want none", st.CapturedSeq)
	}
	if txs := segmentTxs(t, cfg.Spool.Root); len(txs) != 0 {
		t.Errorf("the spool holds %d transactions, want none", len(txs))
	}
	// The driver gives the space of the log back: the log of the primary
	// database does not grow.
	if !waitFor(t, func() bool { return p.Stats().Driver.Checkpoint.Checkpointed > 0 }) {
		t.Errorf("the driver did not write the frames of the log back: %+v", p.Stats().Driver.Checkpoint)
	}
}

// TestTheRuntimeKeepsTheSegmentsWhenAPeerConnected checks that the runtime
// keeps the segments of the spool when a peer connected.
//
// The peer did not apply the segments yet: they are the data it needs.
func TestTheRuntimeKeepsTheSegmentsWhenAPeerConnected(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Spool.Retention = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The peer applies nothing: it holds the segments of the spool.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch}, addr)
	if !waitFor(t, func() bool { return len(src.Stats().Peers) == 1 }) {
		t.Fatalf("the peer did not connect: %+v", src.Stats().Peers)
	}
	createTable(t, d)
	insert(t, d, "a")

	if !waitFor(t, func() bool { return src.Stats().Spool.Segments > 0 }) {
		t.Fatal("the spool holds no segment")
	}
	// The collection rounds that follow do not remove them.
	time.Sleep(100 * time.Millisecond)
	if got := src.Stats().Spool.Segments; got == 0 {
		t.Error("the runtime collected the segments that the peer did not apply")
	}
}

// TestTheRuntimeFreesTheSpoolWhenTheOnlyPeerIsStuck checks that the runtime
// frees the space of the spool when the only peer of the runtime is stuck.
//
// The peer does not acknowledge the stream: it holds the segments of the spool
// back. The runtime lets it go when the spool grows over its limit and the
// segments are collected.
func TestTheRuntimeFreesTheSpoolWhenTheOnlyPeerIsStuck(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool warns about every byte it holds.
	cfg.Spool.WarnBytes = 1
	// Every transaction is a segment of its own.
	cfg.Spool.SegmentMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The peer applies nothing: it holds the segments of the spool.
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch}, addr)
	if !waitFor(t, func() bool { return len(src.Stats().Peers) == 1 }) {
		t.Fatalf("the peer did not connect: %+v", src.Stats().Peers)
	}

	for i := range 10 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	// The segments of the spool are collected: the space is free again.
	if !waitFor(t, func() bool { return src.Stats().Spool.Segments == 0 }) {
		t.Fatalf("the spool holds %d segments, want none: %+v", src.Stats().Spool.Segments, src.Stats())
	}
}

// TestTheRuntimeKeepsTheStreamOfThePeersThatCatchUp checks that the runtime
// does not take the stream of the segments away from a peer that is on its
// way through it.
//
// The peer that is gone does not hold the stream back: it is released and the
// space is free again. The peer that is still working on the stream keeps it.
func TestTheRuntimeKeepsTheStreamOfThePeersThatCatchUp(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool warns about every byte it holds.
	cfg.Spool.WarnBytes = 1
	// Every transaction is a segment of its own.
	cfg.Spool.SegmentMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The first peer applies the first transaction only, the second one
	// applies nothing. The peers take the baseline of the stream: the
	// transactions that follow it enter the stream.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: 1}, addr)
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: epoch}, addr)
	if !waitFor(t, func() bool { return len(src.Stats().Peers) == 2 }) {
		t.Fatalf("the peers did not connect: %+v", src.Stats().Peers)
	}

	for i := range 10 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	// The peer that is behind is released.
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-2")
		return ok && peer.Released
	}) {
		t.Fatalf("the runtime did not release the peer that is behind: %+v", src.Stats().Peers)
	}
	// The peer that is on its way through the stream keeps the segments it
	// did not apply yet.
	peer, ok := peerOf(src.Stats(), "peer-1")
	if !ok {
		t.Fatalf("the runtime does not know the peer: %+v", src.Stats().Peers)
	}
	if peer.UnackedSegments == 0 {
		t.Errorf("the runtime took the stream of the segments away from the peer that is catching up")
	}
}
