package source

import (
	"context"
	"math"
	"testing"
)

// TestTheRuntimeWaitsForAPeerWhenItNeverHadOne checks that the runtime
// captures nothing when no peer ever connected.
//
// The decision is made from the state of the spool: the acknowledgements of
// the peers and the durable acknowledgement of the spool are on the disk and
// a restart does not forget them.
func TestTheRuntimeWaitsForAPeerWhenItNeverHadOne(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p := startRuntime(t, cfg)
	if !p.Stats().Idle {
		t.Error("the runtime does not wait for a peer")
	}
	// The runtime starts again on the same spool: it still waits for a peer.
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := reopenRuntime(t, cfg)
	if !again.Stats().Idle {
		t.Error("the runtime does not wait for a peer after the restart")
	}
}

// TestTheRuntimeCapturesWhenAPeerConnects checks that the capture starts
// when the first peer connects.
//
// The chain of the segments starts over: the epoch is raised and a peer that
// holds an old baseline has to take a new one.
func TestTheRuntimeCapturesWhenAPeerConnects(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch
	if !p.Stats().Idle {
		t.Fatal("the runtime does not wait for a peer")
	}

	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch + 1, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want more than 0", p.Stats().CapturedSeq)
	}
	// The chain of the segments starts over.
	if got := p.Stats().Spool.Epoch; got != epoch+1 {
		t.Errorf("the epoch of the chain is %d, want %d", got, epoch+1)
	}
	// The peer belongs to the new chain: it did not need a resync.
	if got := p.Stats().Resyncs; got != 0 {
		t.Errorf("the runtime asked for %d resyncs, want none", got)
	}
	// The runtime does not wait for a peer any more.
	if p.Stats().Idle {
		t.Error("the runtime waits for a peer again")
	}

	// A second peer joins the chain that is there: the epoch does not move.
	startTestPeer(t, cfg, "peer-2", &peerSink{epoch: epoch + 1, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return len(p.Stats().Peers) == 2 }) {
		t.Fatalf("the runtime knows %d peers, want 2", len(p.Stats().Peers))
	}
	if got := p.Stats().Spool.Epoch; got != epoch+1 {
		t.Errorf("the epoch of the chain is %d, want %d", got, epoch+1)
	}

	// The runtime starts again on the same spool: it does not wait for a
	// peer any more.
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := reopenRuntime(t, cfg)
	if again.Stats().Idle {
		t.Error("the runtime waits for a peer after the restart")
	}
}

// TestTheRuntimeKeepsCapturingAfterItsPeerWentAway checks that the runtime
// does not go back to the idle mode when its peer went away.
//
// The idle mode is one way: a runtime that had a peer captures for ever.
func TestTheRuntimeKeepsCapturingAfterItsPeerWentAway(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch
	stop, _ := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch + 1, limit: math.MaxUint64}, addr)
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
	if p.Stats().Idle {
		t.Error("the runtime waits for a peer again")
	}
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
