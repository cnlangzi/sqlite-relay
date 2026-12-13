package source

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
)

// TestTheRuntimeCollectsTheSpoolWhenNoPeerConnected checks that the runtime
// collects the segments of the spool when no peer ever connected.
//
// There is no backup to keep: the segments are of no use to anyone and the
// retention of the configuration does not hold them back.
func TestTheRuntimeCollectsTheSpoolWhenNoPeerConnected(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The segments are kept for a long time: the runtime collects them
	// anyway.
	cfg.Spool.Retention = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	p := startPeer(t, cfg)
	// The increments are durable and the segments that hold them are gone.
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.Spool.DurableSeq > 0 && st.Spool.Segments == 0 && st.PeerSeq == st.CapturedSeq
	}) {
		t.Fatalf("the spool holds %d segments after %d durable transactions, want none",
			p.Stats().Spool.Segments, p.Stats().Spool.DurableSeq)
	}
	// The segments are gone from the disk.
	if txs := segmentTxs(t, cfg.Spool.Root); len(txs) != 0 {
		t.Errorf("the segments directory holds %d transactions, want none", len(txs))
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
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	// The peer applies nothing: it holds the segments of the spool.
	startTestPeer(t, cfg, "peer-1", &peerSink{}, addr)
	if !waitFor(t, func() bool { return len(src.Stats().Peers) == 1 }) {
		t.Fatalf("the peer did not connect: %+v", src.Stats().Peers)
	}

	if !waitFor(t, func() bool { return src.Stats().Spool.Segments > 0 }) {
		t.Fatal("the spool holds no segment")
	}
	// The collection rounds that follow do not remove them.
	time.Sleep(100 * time.Millisecond)
	if got := src.Stats().Spool.Segments; got == 0 {
		t.Error("the runtime collected the segments that the peer did not apply")
	}
}

// TestTheRuntimeDoesNotStandStillWhenNoPeerConnected checks that the runtime
// keeps capturing when the spool is full and no peer ever connected.
//
// The segments of the spool are collected: the capture has room again, the
// acknowledgement of the capture reaches the driver and the driver gives the
// space of the log back.
func TestTheRuntimeDoesNotStandStillWhenNoPeerConnected(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool holds a few transactions only.
	cfg.Spool.MaxBytes = 64 << 10
	// The driver tries to give the space of the log back often.
	d, err := driver.Open(context.Background(),
		driver.WithDSN(filepath.Join(dir, testDatabaseID)+"?_journal_mode=WAL"),
		driver.WithScanInterval(20*time.Millisecond),
		driver.WithReclaimBytes(1),
		driver.WithReclaimInterval(50*time.Millisecond),
		driver.WithReclaimTimeout(500*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("open the driver: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	cfg.Driver = d
	createTable(t, d)

	p := startPeer(t, cfg)
	for i := range 50 {
		insert(t, d, string(rune('a'+i)))
	}

	// The increments do not fit into the spool: the capture stands still
	// until the collection frees the space.
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 51 }) {
		t.Errorf("the runtime captured %d transactions, want 51", p.Stats().CapturedSeq)
	}
	if p.Stats().SpoolFull {
		t.Error("the runtime stands still: the spool is full")
	}
	// The acknowledgement of the capture reaches the driver.
	if !waitFor(t, func() bool { return p.Stats().Driver.AckPosition.Frame > 0 }) {
		t.Errorf("the driver holds no acknowledged position: %+v", p.Stats().Driver)
	}
	// The driver gives the space of the log back.
	if !waitFor(t, func() bool { return p.Stats().Driver.Reclaim.Done }) {
		t.Errorf("the driver did not give the space of the log back: %+v", p.Stats().Driver.Reclaim)
	}
}
