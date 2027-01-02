package source

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
)

// TestTheRuntimeReportsTheIncrementRateAndETA checks that the catching-up
// peer reports its increment rate and ETA and that the ETA goes back to zero
// when the peer caught up, when the stream moved on and when the peer is
// disabled.
func TestTheRuntimeReportsTheIncrementRateAndETA(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	sink := &peerSink{epoch: epoch, limit: math.MaxUint64, delay: 20 * time.Millisecond}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
	for i := range 30 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	var got PeerStat
	if !waitForIn(t, 20*time.Second, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-1")
		if !ok || peer.IncrementRate <= 0 || peer.UnackedBytes <= 0 || peer.IncrementETA <= 0 {
			return false
		}
		got = peer
		return true
	}) {
		t.Fatalf("the runtime does not report the catching-up peer: %+v", src.Stats().Peers)
	}
	want := time.Duration(float64(got.UnackedBytes) / got.IncrementRate * float64(time.Second))
	tolerance := max(want/5, 10*time.Millisecond)
	if got.IncrementETA < want-tolerance || got.IncrementETA > want+tolerance {
		t.Errorf("the ETA is %v, want about %v (unacked %d bytes at %v bytes per second)",
			got.IncrementETA, want, got.UnackedBytes, got.IncrementRate)
	}

	if !waitForIn(t, 20*time.Second, func() bool {
		st := src.Stats()
		peer, ok := peerOf(st, "peer-1")
		return ok && st.CapturedSeq > 0 && peer.AppliedSeq == st.CapturedSeq && peer.UnackedBytes == 0
	}) {
		t.Fatalf("the peer did not catch up: %+v", src.Stats().Peers)
	}
	if peer, _ := peerOf(src.Stats(), "peer-1"); peer.IncrementETA != 0 {
		t.Errorf("the ETA of the caught-up peer is %v, want 0", peer.IncrementETA)
	}

	before := src.Stats().Spool.Epoch
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}
	if !waitFor(t, func() bool { return src.Stats().Spool.Epoch > before }) {
		t.Fatal("the stream did not move on")
	}
	if peer, ok := peerOf(src.Stats(), "peer-1"); ok && (peer.IncrementRate != 0 || peer.IncrementETA != 0) {
		t.Errorf("the rate of the peer after the stream moved on is %v and the ETA %v, want 0",
			peer.IncrementRate, peer.IncrementETA)
	}

	if err := src.DisablePeer(context.Background(), "peer-1"); err != nil {
		t.Fatalf("DisablePeer: %v", err)
	}
	if peer, ok := peerOf(src.Stats(), "peer-1"); ok {
		if !peer.Disabled {
			t.Errorf("the statistics do not report the disabled peer")
		}
		if peer.IncrementRate != 0 || peer.IncrementETA != 0 {
			t.Errorf("the disabled peer reports the rate %v and the ETA %v, want 0",
				peer.IncrementRate, peer.IncrementETA)
		}
	}
}

// TestTheRuntimeReportsNoIncrementRateForAPeerThatDoesNotAdvance checks that a
// peer that applies nothing reports no rate and no ETA.
func TestTheRuntimeReportsNoIncrementRateForAPeerThatDoesNotAdvance(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Spool.Retention = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	sink := &peerSink{epoch: streamEpoch(src)}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
	insert(t, d, "a")
	insert(t, d, "b")
	if !waitFor(t, func() bool {
		st := src.Stats()
		peer, ok := peerOf(st, "peer-1")
		return ok && st.CapturedSeq >= 2 && peer.UnackedBytes > 0
	}) {
		t.Fatalf("the runtime did not capture the stream: %+v", src.Stats())
	}
	time.Sleep(200 * time.Millisecond)
	peer, ok := peerOf(src.Stats(), "peer-1")
	if !ok {
		t.Fatal("the statistics do not name the peer")
	}
	if peer.IncrementRate != 0 || peer.IncrementETA != 0 {
		t.Errorf("the peer that does not advance reports the rate %v and the ETA %v, want 0",
			peer.IncrementRate, peer.IncrementETA)
	}
}

// TestTheIncrementWindowSlides checks the samples of the window, the rate, the
// ETA and the samples that fall out of the window.
func TestTheIncrementWindowSlides(t *testing.T) {
	now := time.Now()
	var w incrementWindow
	w.reset(now, 3, 0)
	w.add(now.Add(time.Second), 1000)
	if got := w.rate(now.Add(time.Second)); got != 1000 {
		t.Fatalf("the rate is %v, want 1000", got)
	}
	if got := incrementETA(5000, 1000); got != 5*time.Second {
		t.Errorf("the ETA is %v, want 5s", got)
	}
	if got := incrementETA(0, 1000); got != 0 {
		t.Errorf("the ETA of the caught-up peer is %v, want 0", got)
	}
	if got := incrementETA(5000, 0); got != 0 {
		t.Errorf("the ETA without a rate is %v, want 0", got)
	}
	// A huge backlog at a tiny rate does not overflow into a negative ETA.
	if got := incrementETA(1<<30, 0.1); got != time.Duration(math.MaxInt64) {
		t.Errorf("the ETA of the huge backlog is %v, want %v", got, time.Duration(math.MaxInt64))
	}
	// The samples leave the window: the window holds no progress any more.
	if got := w.rate(now.Add(12 * time.Second)); got != 0 {
		t.Errorf("the rate after the window is %v, want 0", got)
	}
	// A peer that does not advance reports no rate.
	w.reset(now.Add(13*time.Second), 3, 2000)
	w.add(now.Add(14*time.Second), 2000)
	if got := w.rate(now.Add(14 * time.Second)); got != 0 {
		t.Errorf("the rate of the peer that does not advance is %v, want 0", got)
	}
	// An epoch change starts the window over.
	w.reset(now.Add(15*time.Second), 4, 2000)
	if w.epoch != 4 || len(w.samples) != 1 {
		t.Errorf("the reset window holds epoch %d and %d samples, want 4 and 1", w.epoch, len(w.samples))
	}
}
