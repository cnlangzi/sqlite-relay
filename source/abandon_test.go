package source

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// abandonConfig returns the configuration of a runtime that gives its chain
// up.
//
// The spool holds a few transactions only and the log of the primary database
// is given up when it grows past its limit.
func abandonConfig(t *testing.T, dir string) Config {
	t.Helper()
	cfg := testConfig(t, dir)
	cfg.Spool.MaxBytes = 64 << 10
	cfg.WALMaxBytes = 64 << 10
	return cfg
}

// abandon makes the runtime give the chain up.
//
// The business keeps writing: the spool fills up, the capture stands still
// and the log of the primary database grows past its limit.
func abandon(t *testing.T, src *Peer, d *driver.Driver) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if src.Stats().Abandons > 0 {
			return
		}
	}
	t.Fatalf("the runtime did not give the chain up: %+v", src.Stats())
}

// TestTheRuntimeGivesTheChainUpWhenTheLogGrowsPastItsLimit checks that the
// runtime gives the chain of the segments up when the log of the primary
// database grows past its limit while the capture stands still.
//
// The log does not wait for a peer that is gone: the runtime writes it back
// into the primary database and starts a new chain. The peers need a new
// baseline.
func TestTheRuntimeGivesTheChainUpWhenTheLogGrowsPastItsLimit(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	// The peer connects and the runtime knows it: the segments of the chain
	// are kept. The chain of a runtime that never had a peer starts over when
	// the first peer connects: the peer joins the chain that is new.
	stop, _ := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: chainEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) > 0
	}) {
		t.Fatal("the runtime did not know the peer")
	}
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the chain: %+v", src.Stats().Peers)
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back.
	stop()

	if got := src.Stats().Abandons; got != 0 {
		t.Fatalf("the runtime gave %d chains up before the log grew, want none", got)
	}
	before := src.Stats()

	abandon(t, src, d)

	st := src.Stats()
	if st.Abandons != 1 {
		t.Errorf("the runtime gave %d chains up, want 1", st.Abandons)
	}
	if st.Spool.Epoch == before.Spool.Epoch {
		t.Errorf("the epoch of the spool is %d, want more than %d", st.Spool.Epoch, before.Spool.Epoch)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	var size, limit int64
	if _, err := fmt.Sscanf(st.SnapshotReason, "the write-ahead log holds %d bytes, the limit is %d bytes", &size, &limit); err != nil {
		t.Fatalf("the reason does not name the size of the log and the limit: %q", st.SnapshotReason)
	}
	if limit != cfg.WALMaxBytes {
		t.Errorf("the reason names the limit %d, want %d", limit, cfg.WALMaxBytes)
	}
	if size <= cfg.WALMaxBytes {
		t.Errorf("the reason names the size %d, want more than %d", size, cfg.WALMaxBytes)
	}
	// The log was written back into the primary database: it does not hold
	// the frames any more.
	if st.Driver.WALBytes*2 >= size {
		t.Errorf("the log holds %d bytes after the rotation, want less than half of %d",
			st.Driver.WALBytes, size)
	}
	if !st.Driver.Reclaim.Truncated {
		t.Errorf("the driver did not shrink the log: %+v", st.Driver.Reclaim)
	}

	// The capture continues: the new chain holds the increments that follow
	// the rotation.
	insert(t, d, "later")
	if !waitFor(t, func() bool {
		st := src.Stats()
		return st.CapturedSeq > 0 && st.Spool.Segments > 0
	}) {
		t.Errorf("the runtime captured %d transactions into %d segments after the rotation, want a new chain",
			src.Stats().CapturedSeq, src.Stats().Spool.Segments)
	}
}

// TestTheRuntimeKeepsTheChainWhenTheLogGrowsAndTheCaptureMoves checks that
// the runtime does not give the chain up while the capture moves.
//
// A big transaction or a bulk import makes the log grow for a moment: the
// capture gives the space of the log back by itself.
func TestTheRuntimeKeepsTheChainWhenTheLogGrowsAndTheCaptureMoves(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The log is small enough to be given up right away.
	cfg.WALMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer connects: the runtime captures and the capture moves.
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: chainEpoch(src), limit: math.MaxUint64}, addr)
	for i := range 20 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}
	// The capture moves: the spool has room again and the log shrinks.
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src.Stats().CapturedSeq)
	}
	time.Sleep(200 * time.Millisecond)
	if got := src.Stats().Abandons; got != 0 {
		t.Errorf("the runtime gave %d chains up, want none", got)
	}
}

// TestThePeerThatComesBackAfterTheRotationNeedsANewBaseline checks that the
// peers have to take a new baseline after the runtime gave the chain up.
//
// The epoch of the chain is raised: the peer that comes back with the epoch of
// the old chain is told that it needs a new baseline.
func TestThePeerThatComesBackAfterTheRotationNeedsANewBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	// The peer connects and the runtime knows it: the segments of the chain
	// are kept. The chain of a runtime that never had a peer starts over when
	// the first peer connects: the peer joins the chain that is new.
	stop, _ := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: chainEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) > 0
	}) {
		t.Fatal("the runtime did not know the peer")
	}
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the chain: %+v", src.Stats().Peers)
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back.
	stop()

	abandon(t, src, d)

	// The peer that comes back with the epoch of the old chain ends with the
	// resync of the protocol.
	_, errCh := startTestPeer(t, cfg, "peer-1", &peerSink{limit: math.MaxUint64}, addr)
	select {
	case err := <-errCh:
		if !errors.Is(err, protocol.ErrResyncRequired) {
			t.Fatalf("the peer ended with %v, want %v", err, protocol.ErrResyncRequired)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the peer did not hear that it needs a new baseline")
	}

	// The peer that asks for a snapshot gets one.
	sink := &snapshotSink{
		peerSink: peerSink{limit: math.MaxUint64},
		needs:    true,
		begun:    make(chan struct{}),
	}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	select {
	case <-sink.begun:
	case <-time.After(30 * time.Second):
		t.Fatal("the source did not send the snapshot")
	}
}

// snapshotSink is a sink that takes a snapshot to establish its baseline.
type snapshotSink struct {
	peerSink
	// needs reports that the sink has no baseline yet.
	needs bool
	// begun is closed when the sink takes the snapshot.
	begun chan struct{}
	once  sync.Once
}

// NeedsSnapshot reports whether the sink has no baseline yet.
func (s *snapshotSink) NeedsSnapshot() bool {
	return s.needs
}

// BeginSnapshot starts the installation of a snapshot.
func (s *snapshotSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta) (io.Writer, error) {
	s.once.Do(func() { close(s.begun) })
	return io.Discard, nil
}

// CommitSnapshot finishes the installation of the snapshot.
func (s *snapshotSink) CommitSnapshot(ctx context.Context) error {
	return nil
}
