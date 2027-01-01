package source

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestThePeersThatAskForABaselineShareTheAnchor checks that the peers that
// ask for a baseline at the same time share the file of the anchor.
//
// The chain has no anchor: the first peer that asks for one starts the
// production and the peers that ask while it runs join it. A runtime that
// releases the anchor of the chain while it is produced writes a second file
// of the baseline at the same time and the primary database is copied twice.
//
// A peer that asks for a baseline after the last reader closed the file of
// the anchor gets a new anchor: the chain moved on and the file of the old
// anchor is gone.
func TestThePeersThatAskForABaselineShareTheAnchor(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	// The peers ask for a baseline at the same time: the callback of the
	// protocol holds every peer back until the last one connected.
	const peers = 4
	var mu sync.Mutex
	connected := map[string]bool{}
	ready := make(chan struct{})
	var readyOnce sync.Once
	cfg.Protocol.OnPeerConnected = func(ctx context.Context, peerID string, mode protocol.Mode) error {
		mu.Lock()
		connected[peerID] = true
		last := len(connected) == peers
		mu.Unlock()
		if last {
			readyOnce.Do(func() { close(ready) })
		}
		select {
		case <-ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	src, addr := startPeerAt(t, cfg)
	names := watchSnapshotNames(t, cfg.SnapshotDir)

	sinks := make([]*peerSink, peers)
	for i := range sinks {
		sinks[i] = &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	}
	start := make(chan struct{})
	for i := range sinks {
		go func(i int) {
			<-start
			pcfg := cfg.Protocol
			pcfg.PeerID = fmt.Sprintf("peer-%d", i)
			p, err := protocol.NewPeer(pcfg, sinks[i])
			if err != nil {
				t.Errorf("NewPeer: %v", err)
				return
			}
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			_ = p.Run(ctx, addr)
		}(i)
	}
	close(start)
	for i := range sinks {
		if !waitFor(t, sinks[i].hasBaseline) {
			t.Fatalf("the peer %d did not take the baseline", i)
		}
	}

	seen, most := names()
	if most > 1 {
		t.Errorf("the runtime wrote %d files of a baseline at the same time, want one: %v", most, seen)
	}
	if len(seen) == 0 {
		t.Error("the runtime wrote no file of a baseline")
	}
}

// TestTheCopyOfAFullPeerDoesNotTouchTheChain checks that a copy of the
// primary database does not touch the chain of the spool.
//
// A peer of the full mode does not consume the chain: the copy does not
// suspend the capture, it does not move the capture cursor of the driver and
// it does not drain the chain.
func TestTheCopyOfAFullPeerDoesNotTouchTheChain(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)

	// The capture of the runtime runs while the copy is taken.
	suspended := make(chan struct{}, 1)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			src.gateMu.Lock()
			n := src.suspends
			src.gateMu.Unlock()
			if n > 0 {
				select {
				case suspended <- struct{}{}:
				default:
				}
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()

	before := src.Stats().CapturedSeq
	full := &fullSink{}
	stopFull := startFullPeer(t, cfg, "full-1", full, addr)
	defer stopFull()
	for i := range 20 {
		insert(t, d, fmt.Sprintf("v%d", i))
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)

	select {
	case <-suspended:
		t.Error("the copy of the full peer suspended the capture")
	default:
	}
	if after := src.Stats().CapturedSeq; after <= before {
		t.Errorf("the runtime captured %d transactions, want more than the %d it captured before the copy", after, before)
	}
}

// TestTheCopyOfAFullPeerDoesNotOpenTheCapture checks that only the anchor of
// the chain opens the capture of the driver.
//
// The chain is broken and a peer that consumes the chain stays connected: the
// peers need a new baseline. A peer of the full mode asks for a copy of the
// database: the copy does not open the capture and the runtime keeps
// reporting that the peers need a new baseline.
func TestTheCopyOfAFullPeerDoesNotOpenTheCapture(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)

	// The chain is broken: the peers need a new baseline.
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}

	// A peer of the full mode asks for a copy of the database. The mode of
	// the peer travels in the context: the copy lane of the producer
	// serves it.
	provider := &snapshotProvider{p: src}
	_, r, err := provider.Snapshot(protocol.WithSnapshotMode(context.Background(), protocol.ModeFull))
	if err != nil {
		t.Fatalf("the copy of the database: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("close the copy: %v", err)
	}

	st := src.Stats()
	if st.Capturing {
		t.Error("the copy of the full peer opened the capture")
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
}

// TestThePeerThatTakesItsBaselineWhileTheBusinessWritesDoesNotNeedASecondOne
// checks that the peer that takes its baseline while the business writes does
// not need a second one.
//
// The frames that were committed after the boundary of the anchor stay in the
// log until the capture took them. The log is not reset while the anchor is
// produced and the chain of the peer is not broken.
func TestThePeerThatTakesItsBaselineWhileTheBusinessWritesDoesNotNeedASecondOne(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The periodic work of the driver runs often: the checkpoint manager
	// writes the frames of the log back while the capture is closed.
	d, _ := newTestDriverWith(t, dir, driver.WithScanInterval(5*time.Millisecond))
	cfg.Driver = d
	createTable(t, d)
	// The database is big: the checksum of the manifest takes a while and
	// the log may be reset while the anchor is produced.
	insertBlob(t, d, 8<<20)

	src, addr := startPeerAt(t, cfg)
	epoch := src.Stats().Spool.Epoch

	// The business writes while the peer takes its baseline.
	stop := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			insert(t, d, fmt.Sprintf("v%d", i))
			time.Sleep(2 * time.Millisecond)
		}
	}()
	defer close(stop)

	sink := &peerSink{epoch: epoch, limit: math.MaxUint64}
	stopPeer, _ := startTestPeer(t, cfg, "peer-1", sink, addr)
	defer stopPeer()
	// The production of the anchor takes a while: the database of the
	// primary is big.
	deadline := time.Now().Add(60 * time.Second)
	for !sink.hasBaseline() {
		if time.Now().After(deadline) {
			t.Fatal("the peer did not take the baseline")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The chain of the peer was not broken: the runtime did not ask for a
	// resync and the epoch of the spool did not move.
	time.Sleep(300 * time.Millisecond)
	st := src.Stats()
	if st.Resyncs != 0 {
		t.Errorf("the runtime asked for %d resyncs, want none", st.Resyncs)
	}
	if st.Spool.Epoch != epoch {
		t.Errorf("the epoch of the spool is %d, want %d", st.Spool.Epoch, epoch)
	}
	if got := sink.commits; got != 1 {
		t.Errorf("the peer installed %d baselines, want one", got)
	}
}

// watchSnapshotNames watches the directory of the snapshots.
//
// The returned function stops the watcher and returns the names of the files
// it has seen and the largest number of files that were on the disk at the
// same time.
//
// A peer that asks for a baseline after the last reader closed the file of
// the anchor gets a new anchor: the chain moved on and the file of the old
// anchor is gone. Two files on the disk at the same time mean that the
// anchor was released while it was produced.
func watchSnapshotNames(t *testing.T, dir string) func() ([]string, int) {
	t.Helper()
	var mu sync.Mutex
	names := map[string]bool{}
	most := 0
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
			mu.Lock()
			live := 0
			for _, e := range entries {
				if filepath.Ext(e.Name()) == ".db" {
					names[e.Name()] = true
					live++
				}
			}
			if live > most {
				most = live
			}
			mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()
	var once sync.Once
	stop := func() ([]string, int) {
		once.Do(func() { close(done) })
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, 0, len(names))
		for name := range names {
			out = append(out, name)
		}
		return out, most
	}
	t.Cleanup(func() { stop() })
	return stop
}
