package source

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// abandonWALMaxBytes is the limit of the write-ahead log of the primary
// database in the tests that give the stream up.
//
// The limit of the spool has to be the bigger one: the spool holds the
// increments of the stream and the log holds the frames of the generation of
// the log that is alive.
const abandonWALMaxBytes = 32 << 10

// abandonConfig returns the configuration of a runtime that gives its stream
// up.
//
// The spool holds a few transactions only and the log of the primary database
// is given up when it grows past the limit of the driver.
func abandonConfig(t *testing.T, dir string) Config {
	t.Helper()
	cfg := testConfig(t, dir)
	cfg.Spool.MaxBytes = 64 << 10
	return cfg
}

// abandonDriver opens the driver of a runtime that gives its stream up.
//
// The periodic work of the driver does not run: the runtime gives the stream
// up and not the forced reclaim of the driver, which writes the log back and
// breaks the stream in another way.
func abandonDriver(t *testing.T, dir string, opts ...driver.Option) (*driver.Driver, string) {
	t.Helper()
	return newTestDriverWith(t, dir, append([]driver.Option{
		driver.WithWALMaxBytes(abandonWALMaxBytes),
		driver.WithScanInterval(time.Hour),
	}, opts...)...)
}

// abandon makes the runtime give the stream up.
//
// The business keeps writing: the spool fills up, the capture stands still
// and the log of the primary database grows past its limit. The business
// stops writing when the stream is gone: the log is written back into the
// primary database and the business writes into it again.
func abandon(t *testing.T, src *Peer, d *driver.Driver) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	epoch := src.Stats().Spool.Epoch
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if src.Stats().Spool.Epoch != epoch {
			return
		}
	}
	t.Fatalf("the runtime did not give the stream up: %+v", src.Stats())
}

// TestTheRuntimeGivesTheStreamUpWhenTheLogGrowsPastItsLimit checks that the
// runtime gives the stream of the segments up when the log of the primary
// database grows past its limit while the capture stands still.
//
// The log does not wait for a peer that is gone: the runtime writes it back
// into the primary database and starts a new stream. The peers need a new
// baseline.
func TestTheRuntimeGivesTheStreamUpWhenTheLogGrowsPastItsLimit(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	// The peer connects and the runtime knows it: the segments of the stream
	// are kept. The stream of a runtime that never had a peer starts over when
	// the first peer connects: the peer joins the stream that is new.
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) > 0
	}) {
		t.Fatal("the runtime did not know the peer")
	}
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the stream: %+v", src.Stats().Peers)
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back.
	stop()

	if got := src.Stats().Abandons; got != 0 {
		t.Fatalf("the runtime gave %d streams up before the log grew, want none", got)
	}
	before := src.Stats()

	abandon(t, src, d)
	if !waitFor(t, func() bool { return src.Stats().Abandons > 0 }) {
		t.Fatalf("the runtime did not give the stream up: %+v", src.Stats())
	}

	st := src.Stats()
	if st.Abandons != 1 {
		t.Errorf("the runtime gave %d streams up, want 1", st.Abandons)
	}
	if st.Spool.Epoch == before.Spool.Epoch {
		t.Errorf("the epoch of the spool is %d, want more than %d", st.Spool.Epoch, before.Spool.Epoch)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	var size, limit int64
	if _, err := fmt.Sscanf(st.SnapshotReason, "the write-ahead log holds %d bytes that are not in the spool yet, the limit is %d bytes", &size, &limit); err != nil {
		t.Fatalf("the reason does not name the size of the log and the limit: %q", st.SnapshotReason)
	}
	if limit != cfg.Spool.MaxBytes {
		t.Errorf("the reason names the limit %d, want %d", limit, cfg.Spool.MaxBytes)
	}
	if size <= cfg.Spool.MaxBytes {
		t.Errorf("the reason names the size %d, want more than %d", size, cfg.Spool.MaxBytes)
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

	// The stream has no baseline: the capture is closed.
	if src.Stats().Capturing {
		t.Error("the runtime captures without a baseline")
	}

	// The peer takes a new baseline: the new stream holds the increments that
	// follow the rotation.
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: src.Stats().Spool.Epoch, limit: math.MaxUint64}, addr)
	insert(t, d, "later")
	if !waitFor(t, func() bool {
		st := src.Stats()
		return st.CapturedSeq > 0 && st.Spool.Segments > 0
	}) {
		t.Errorf("the runtime captured %d transactions into %d segments after the rotation, want a new stream",
			src.Stats().CapturedSeq, src.Stats().Spool.Segments)
	}
}

// TestTheRuntimeKeepsTheStreamWhenTheFileOfTheLogIsBig checks that the
// runtime does not give the stream up when the file of the write-ahead log is
// bigger than the limit of the spool.
//
// The file of the log keeps the frames of the generations that are gone: it
// is the high water mark of the log and it does not shrink when the frames
// are written back. The runtime compares the bytes that are not in the spool
// yet with the limit of the spool and not the size of the file.
func TestTheRuntimeKeepsTheStreamWhenTheFileOfTheLogIsBig(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back and the spool fills up.
	stop()

	// The business writes until the spool is full: the file of the log is the
	// high water mark of the log and it is bigger than the limit of the
	// spool.
	for range 500 {
		insert(t, d, "row")
		if src.Stats().SpoolFull {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !src.Stats().SpoolFull {
		t.Fatalf("the spool is not full: %+v", src.Stats().Spool)
	}
	st := src.Stats()
	if st.Driver.WALBytes <= cfg.Spool.MaxBytes {
		t.Fatalf("the file of the log holds %d bytes, want more than the %d bytes of the limit",
			st.Driver.WALBytes, cfg.Spool.MaxBytes)
	}
	// The stream is not given up: the log holds less than the limit of the
	// spool outside of the spool.
	if st.Driver.WALUnackedBytes > cfg.Spool.MaxBytes {
		t.Fatalf("the log holds %d bytes that are not in the spool yet, want at most %d",
			st.Driver.WALUnackedBytes, cfg.Spool.MaxBytes)
	}
	if st.Abandons != 0 {
		t.Errorf("the runtime gave %d streams up, want none", st.Abandons)
	}
	if st.SnapshotRequired {
		t.Error("the runtime reports that the peers need a new baseline")
	}

	// The business keeps writing: the frames that are not in the spool yet
	// grow past the limit of the spool and the runtime gives the stream up.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		insert(t, d, "row")
		if src.Stats().Abandons > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	st = src.Stats()
	if st.Abandons != 1 {
		t.Fatalf("the runtime gave %d streams up, want 1: %+v", st.Abandons, st.Driver)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
}

// TestTheRuntimeDoesNotGiveTheStreamUpWithoutDurableContent checks that the
// runtime does not give the stream up when the spool holds nothing that is
// durable.
//
// A stream that holds nothing has no segments to give up: the epoch is not
// raised for it and the peers keep the baseline they have.
func TestTheRuntimeDoesNotGiveTheStreamUpWithoutDurableContent(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)

	// The capture stands still: the spool holds nothing that is durable.
	ctx := context.Background()
	resume, err := src.Suspend(ctx)
	if err != nil {
		t.Fatalf("suspend the capture: %v", err)
	}
	defer resume()

	// The business writes into the log: it grows past the limit of the spool.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	for range 50 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if got := src.Stats().Driver.WALUnackedBytes; got <= cfg.Spool.MaxBytes {
		t.Fatalf("the log holds %d bytes that are not in the spool yet, want more than the %d bytes of the limit",
			got, cfg.Spool.MaxBytes)
	}

	// The stream is not given up: there is nothing in the spool to give up.
	if err := src.abandonIfTooLarge(ctx); err != nil {
		t.Fatalf("abandonIfTooLarge: %v", err)
	}
	st := src.Stats()
	if st.Abandons != 0 {
		t.Errorf("the runtime gave %d streams up, want none", st.Abandons)
	}
	if st.SnapshotRequired {
		t.Error("the runtime reports that the peers need a new baseline")
	}
}

// TestTheRuntimeGivesTheStreamUpWhenTheSpoolTakesNothing checks that the
// runtime gives the stream up when the log holds more bytes than the spool
// may hold and the spool takes nothing.
//
// The transactions that do not fit into the spool wait for it and the frames
// of the log that the spool does not take are of no use to anybody. The log
// grows until the disk of the business is full: the runtime writes the log
// back and the space of the log is free again.
func TestTheRuntimeGivesTheStreamUpWhenTheSpoolTakesNothing(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The capture stands still: the transactions wait for the spool and the
	// spool holds nothing that is durable.
	ctx := context.Background()
	resume, err := src.Suspend(ctx)
	if err != nil {
		t.Fatalf("suspend the capture: %v", err)
	}
	defer resume()

	// The business writes into the log: it grows past the limit of the spool.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	for range 50 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if got := src.Stats().Driver.WALUnackedBytes; got <= cfg.Spool.MaxBytes {
		t.Fatalf("the log holds %d bytes that are not in the spool yet, want more than the %d bytes of the limit",
			got, cfg.Spool.MaxBytes)
	}
	// The transactions that wait for the spool: they do not fit into it.
	src.setPending([]spool.Tx{testTx(1, 32)}, spool.ErrSpoolFull)

	// The stream is given up: the log is written back and the space of the
	// log is free again.
	if err := src.abandonIfTooLarge(ctx); err != nil {
		t.Fatalf("abandonIfTooLarge: %v", err)
	}
	st := src.Stats()
	if st.Abandons != 1 {
		t.Errorf("the runtime gave %d streams up, want 1", st.Abandons)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if !st.Driver.Reclaim.Truncated {
		t.Errorf("the driver did not shrink the log: %+v", st.Driver.Reclaim)
	}
}

// TestTheRuntimeKeepsTheStreamWhenTheLogGrowsAndTheCaptureMoves checks that
// the runtime does not give the stream up while the capture moves.
//
// The log of the primary database grows with the business and it does not
// shrink: a capture that moves gives the space of the log back by itself. The
// stream is only given up when the capture stands still and the log grew past
// the limit.
func TestTheRuntimeKeepsTheStreamWhenTheLogGrowsAndTheCaptureMoves(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer takes the baseline: the capture starts and the transactions
	// that follow enter the stream.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	for i := range 20 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}
	// The capture moves: the spool has room again and the log shrinks.
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src.Stats().CapturedSeq)
	}
	time.Sleep(200 * time.Millisecond)
	if got := src.Stats().Abandons; got != 0 {
		t.Errorf("the runtime gave %d streams up, want none", got)
	}
}

// TestTheRuntimeKeepsTheStreamWhenTheLogCannotBeWrittenBack checks that the
// runtime does not give the stream up when the log of the primary database
// cannot be written back.
//
// The frames that are in the log are not in the database file: the peers
// would get a baseline that does not hold them. The runtime tries again in
// the next round of the collection.
func TestTheRuntimeKeepsTheStreamWhenTheLogCannotBeWrittenBack(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	// The driver cannot hold the business: it cannot write the log back.
	d, _ := abandonDriver(t, dir, driver.WithQuiescer(failingQuiescer{}))
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer connects and the runtime knows it: the segments of the stream
	// are kept.
	stop, _ := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) > 0
	}) {
		t.Fatal("the runtime did not know the peer")
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back.
	stop()
	epoch := src.Stats().Spool.Epoch

	// The business writes until the spool is full and the log of the primary
	// database grew past its limit.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		st := src.Stats()
		if st.SpoolFull && st.Driver.WALLiveBytes > abandonWALMaxBytes {
			break
		}
	}
	if !src.Stats().SpoolFull {
		t.Fatal("the runtime did not report that the spool is full")
	}

	// The runtime tries to give the stream up and fails: the epoch is not
	// raised.
	if !waitFor(t, func() bool { return src.Stats().LastError != "" }) {
		t.Fatal("the runtime did not report the failure of the abandon")
	}
	st := src.Stats()
	if st.Spool.Epoch != epoch {
		t.Errorf("the epoch of the spool is %d, want %d", st.Spool.Epoch, epoch)
	}
	if st.Abandons != 0 {
		t.Errorf("the runtime gave %d streams up, want none", st.Abandons)
	}
}

// TestTheCollectionGivesTheStreamUpWhenATransactionDoesNotFit checks that the
// collection gives the stream up when it finds a transaction that does not fit
// into the spool.
//
// The capture round and the collection write the transactions that did not fit
// into the spool: the stream is given up in both cases. A transaction that does
// not fit into the spool is never written into it: the stream would have a
// hole and the peers would never get the frames of the transaction.
func TestTheCollectionGivesTheStreamUpWhenATransactionDoesNotFit(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The transaction enters the spool: there is a stream of the segments to
	// give up.
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src.Stats().CapturedSeq)
	}

	// The capture stands still: the round does not write the transactions
	// that wait for the spool.
	ctx := context.Background()
	resume, err := src.Suspend(ctx)
	if err != nil {
		t.Fatalf("suspend the capture: %v", err)
	}
	defer resume()

	// The business writes into the log: it grows past the limit of the
	// spool.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	for range 50 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if got := src.Stats().Driver.WALUnackedBytes; got <= cfg.Spool.MaxBytes {
		t.Fatalf("the log holds %d bytes that are not in the spool yet, want more than the %d bytes of the limit",
			got, cfg.Spool.MaxBytes)
	}

	// The transactions that did not fit into the spool: the small one fits
	// into it now and the big one does not fit into it at all.
	src.setPending([]spool.Tx{testTx(1, 1), testTx(2, 32)}, spool.ErrSpoolFull)

	if err := src.abandonIfTooLarge(ctx); err != nil {
		t.Fatalf("abandonIfTooLarge: %v", err)
	}
	st := src.Stats()
	if st.Abandons != 1 {
		t.Errorf("the runtime gave %d streams up, want 1", st.Abandons)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if !strings.Contains(st.SnapshotReason, "does not fit into the spool") {
		t.Errorf("the reason does not name the transaction that did not fit: %q", st.SnapshotReason)
	}
}

// failingQuiescer is a quiescer that cannot hold the business.
//
// The driver writes the log back while it holds the business: the hold fails
// and the log stays in the log.
type failingQuiescer struct{}

// Acquire lets the business through.
func (q failingQuiescer) Acquire(ctx context.Context) error { return nil }

// Release does nothing.
func (q failingQuiescer) Release() {}

// Quiesce does nothing.
func (q failingQuiescer) Quiesce(ctx context.Context) error { return nil }

// Resume does nothing.
func (q failingQuiescer) Resume() {}

// Quiesced reports that the gate is open.
func (q failingQuiescer) Quiesced() bool { return false }

// Hold fails: the business cannot be held.
func (q failingQuiescer) Hold(ctx context.Context) (func(), error) {
	return nil, errors.New("source: the business cannot be held")
}

// TestThePeerThatComesBackAfterTheRotationNeedsANewBaseline checks that the
// peers have to take a new baseline after the runtime gave the stream up.
//
// The epoch of the stream is raised: the peer that comes back with the epoch of
// the old stream is told that it needs a new baseline.
func TestThePeerThatComesBackAfterTheRotationNeedsANewBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The peer connects and the runtime knows it: the segments of the stream
	// are kept.
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) > 0
	}) {
		t.Fatal("the runtime did not know the peer")
	}
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the stream: %+v", src.Stats().Peers)
	}
	// The peer goes away: its acknowledgement holds the segments of the
	// spool back.
	stop()

	abandon(t, src, d)

	// The peer that comes back with the epoch of the old stream ends with the
	// resync of the protocol: it holds a baseline that does not belong to the
	// stream any more.
	_, errCh := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64, baselineTaken: true}, addr)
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
		peerSink:  peerSink{limit: math.MaxUint64},
		needs:     true,
		begun:     make(chan struct{}),
		committed: make(chan struct{}),
	}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	select {
	case <-sink.begun:
	case <-time.After(30 * time.Second):
		t.Fatal("the source did not send the snapshot")
	}
}

// TestTheRuntimeGivesTheStreamUpWhenATransactionDoesNotFit checks that the
// runtime gives the stream of the segments up when a transaction does not fit
// into the spool.
//
// A transaction that is bigger than the whole spool never fits into it: the
// runtime writes the log back into the primary database, it raises the epoch
// and the peers need a new baseline.
func TestTheRuntimeGivesTheStreamUpWhenATransactionDoesNotFit(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The transaction is bigger than the spool.
	insertBlob(t, d, 128<<10)

	if !waitFor(t, func() bool { return src.Stats().Abandons > 0 }) {
		t.Fatalf("the runtime did not give the stream up: %+v", src.Stats())
	}
	st := src.Stats()
	if st.Abandons != 1 {
		t.Errorf("the runtime gave %d streams up, want 1", st.Abandons)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if st.TxTooLargeBytes <= cfg.Spool.MaxBytes {
		t.Errorf("the runtime reports a transaction of %d bytes, want more than the %d bytes of the spool",
			st.TxTooLargeBytes, cfg.Spool.MaxBytes)
	}
	// The reason of the broken stream and the failure of the last round name
	// the size of the transaction and the limit of the spool.
	for _, s := range []string{st.SnapshotReason, st.LastError} {
		if !strings.Contains(s, strconv.FormatInt(st.TxTooLargeBytes, 10)) {
			t.Errorf("%q does not name the size of the transaction", s)
		}
		if !strings.Contains(s, strconv.FormatInt(cfg.Spool.MaxBytes, 10)) {
			t.Errorf("%q does not name the limit of the spool", s)
		}
	}
	// The runtime does not hold the transaction: it never fits into the
	// spool and the stream is given up with it.
	if src.hasPending() {
		t.Error("the runtime still holds the transaction that did not fit into the spool")
	}
	// The log was written back into the primary database: it does not hold
	// the frames of the transaction any more.
	if st.Driver.WALBytes >= st.TxTooLargeBytes {
		t.Errorf("the log holds %d bytes, want less than the %d bytes of the transaction",
			st.Driver.WALBytes, st.TxTooLargeBytes)
	}

	// The stream has no baseline: the capture is closed.
	if src.Stats().Capturing {
		t.Error("the runtime captures without a baseline")
	}

	// The peer takes a new baseline: the transaction is not written again and
	// the stream that follows holds the increments that come after it.
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: src.Stats().Spool.Epoch, limit: math.MaxUint64}, addr)
	insert(t, d, "later")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Errorf("the runtime captured %d transactions, want the ones that follow the transaction",
			src.Stats().CapturedSeq)
	}
	if got := src.Stats().Abandons; got != 1 {
		t.Errorf("the runtime gave %d streams up, want 1", got)
	}
}

// TestTheBaselineOfTheStreamThatWasGivenUpHoldsTheRowsOfThePrimary checks
// that the baseline the peers take after the stream was given up holds the
// rows of the primary database.
//
// The log is written back into the primary database before the epoch is
// raised: the frames that were in the log are in the baseline of the new
// stream.
func TestTheBaselineOfTheStreamThatWasGivenUpHoldsTheRowsOfThePrimary(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, path := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The transaction is bigger than the spool.
	insertBlob(t, d, 128<<10)
	if !waitFor(t, func() bool { return src.Stats().Abandons > 0 }) {
		t.Fatalf("the runtime did not give the stream up: %+v", src.Stats())
	}

	// The peer that comes back takes a new baseline.
	sink := &snapshotSink{
		peerSink:  peerSink{limit: math.MaxUint64},
		needs:     true,
		begun:     make(chan struct{}),
		committed: make(chan struct{}),
	}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	select {
	case <-sink.committed:
	case <-time.After(30 * time.Second):
		t.Fatal("the source did not send the snapshot")
	}

	// The baseline holds the rows of the primary database: the transaction
	// that did not fit into the spool is in it.
	baseline := filepath.Join(dir, "baseline.db")
	if err := os.WriteFile(baseline, sink.buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write the baseline: %v", err)
	}
	want := rowCount(t, path)
	if got := rowCount(t, baseline); got != want {
		t.Errorf("the baseline holds %d rows, want %d", got, want)
	}
}

// snapshotSink is a sink that takes a snapshot to establish its baseline.
type snapshotSink struct {
	peerSink
	// needs reports that the sink has no baseline yet.
	needs bool
	// begun is closed when the sink takes the snapshot.
	begun chan struct{}
	// committed is closed when the snapshot is installed.
	committed chan struct{}
	// buf holds the bytes of the snapshot.
	buf  bytes.Buffer
	once sync.Once
	done sync.Once
}

// NeedsSnapshot reports that the sink has no baseline yet.
func (s *snapshotSink) NeedsSnapshot() bool {
	return s.needs
}

// BeginSnapshot starts the installation of a snapshot.
func (s *snapshotSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta) (io.Writer, error) {
	s.once.Do(func() { close(s.begun) })
	return &s.buf, nil
}

// CommitSnapshot finishes the installation of the snapshot.
func (s *snapshotSink) CommitSnapshot(ctx context.Context) error {
	s.done.Do(func() { close(s.committed) })
	return s.peerSink.CommitSnapshot(ctx)
}
