package source

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// TestTheRuntimeProtectsThePrimaryDatabaseWhenTheCaptureStalls checks that
// the runtime stops the relay when the write-ahead log of the primary
// database is at its budget and the capture stands still.
//
// The peer that is gone holds the segments of the spool back: the spool fills
// up and the capture stands still. The runtime protects the primary database:
// the capture is closed, the peers are refused and the stream of the segments
// is gone. The peers need a new baseline.
func TestTheRuntimeProtectsThePrimaryDatabaseWhenTheCaptureStalls(t *testing.T) {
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
	epoch := src.Stats().Spool.Epoch
	// The peer goes away: its acknowledgement holds the segments of the spool
	// back and the spool fills up.
	stop()

	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	st := src.Stats()
	if st.ProtectionCount != 1 {
		t.Errorf("the runtime protected the primary database %d times, want 1", st.ProtectionCount)
	}
	if !st.Protected {
		t.Error("the runtime does not report that it protects the primary database")
	}
	if st.ProtectionSince.IsZero() {
		t.Error("the runtime does not report when it began to protect the primary database")
	}
	if st.Spool.Epoch == epoch {
		t.Errorf("the epoch of the spool is %d, want more than %d", st.Spool.Epoch, epoch)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	// The capture is closed: the driver has no consumer and it writes the
	// frames of the log back on its own.
	if st.Capturing {
		t.Error("the runtime captures while it protects the primary database")
	}
	// The reason names the size of the log and the limit of the driver.
	var size, limit int64
	if _, err := fmt.Sscanf(st.ProtectionReason,
		"the write-ahead log holds %d bytes, the limit is %d bytes and the capture stands still",
		&size, &limit); err != nil {
		t.Fatalf("the reason does not name the size of the log and the limit: %q", st.ProtectionReason)
	}
	if limit != abandonWALMaxBytes {
		t.Errorf("the reason names the limit %d, want %d", limit, abandonWALMaxBytes)
	}
	if size < abandonWALMaxBytes {
		t.Errorf("the reason names the size %d, want at least %d", size, abandonWALMaxBytes)
	}
}

// TestTheRuntimeRefusesThePeersWhileItProtectsThePrimaryDatabase checks that
// the peers do not get in while the runtime protects the primary database.
//
// The admission is closed: the peers that connect are refused and no
// baseline is produced for them.
func TestTheRuntimeRefusesThePeersWhileItProtectsThePrimaryDatabase(t *testing.T) {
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
	stop()

	writeUntilProtected(t, src, d)

	// The peer that connects is refused: the runtime protects the primary
	// database.
	sink := &peerSink{epoch: src.Stats().Spool.Epoch, limit: math.MaxUint64}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	if !waitFor(t, func() bool {
		err := src.proto.LastError()
		return err != nil && strings.Contains(err.Error(), "protects the primary database")
	}) {
		t.Fatalf("the source did not refuse the peer: %v", src.proto.LastError())
	}
	if sink.hasBaseline() {
		t.Error("the peer took a baseline while the runtime protects the primary database")
	}
}

// TestTheRuntimeDoesNotProtectThePrimaryDatabaseWhenTheCaptureMoves checks
// that a healthy capture is not stopped.
//
// The capture moves: the durable sequence number of the spool advances and the
// log of the primary database gives its space back by itself. The runtime
// does not protect the primary database.
func TestTheRuntimeDoesNotProtectThePrimaryDatabaseWhenTheCaptureMoves(t *testing.T) {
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
	// The peer applies the stream: the segments of the spool are collected
	// and the capture moves.
	//
	// The business writes enough to push the log past its budget: the frames
	// of the generation that is alive stay in the log because the periodic
	// work of the driver does not run. The capture moves all the same.
	for i := range 10 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src.Stats().CapturedSeq)
	}
	time.Sleep(200 * time.Millisecond)
	if live := src.Stats().Driver.WALLiveBytes; live <= abandonWALMaxBytes {
		t.Fatalf("the log holds %d bytes, want more than the %d bytes of the budget",
			live, abandonWALMaxBytes)
	}
	st := src.Stats()
	if st.Protected {
		t.Errorf("the runtime protects the primary database while the capture moves: %+v", st)
	}
	if st.Abandons != 0 {
		t.Errorf("the runtime gave %d streams up, want none", st.Abandons)
	}
	if !st.Capturing {
		t.Error("the runtime does not capture while the stream is alive")
	}
}

// waitForProtection waits until the runtime protects the primary database.
//
// The protection closes the admission first and gives the stream of the
// segments up afterwards: the test waits for the whole of it.
func waitForProtection(t *testing.T, src *Peer, epoch uint64) {
	t.Helper()
	if !waitFor(t, func() bool {
		st := src.Stats()
		return st.Protected && st.Spool.Epoch != epoch && st.SnapshotRequired && !st.Capturing
	}) {
		t.Fatalf("the runtime did not protect the primary database: %+v", src.Stats())
	}
}

// writeUntilProtected writes into the primary database until the runtime
// protects it.
func writeUntilProtected(t *testing.T, src *Peer, d *driver.Driver) {
	t.Helper()
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if src.Stats().Protected {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the runtime did not protect the primary database: %+v", src.Stats())
}

// TestTheRuntimeIsolatesThePeerThatDoesNotMakeProgress checks that the
// runtime isolates the peer that does not apply the stream.
//
// The peer holds the threshold of the collection back: the segments it did
// not apply may not be collected and the spool grows until the whole relay
// has to be stopped. The runtime takes the peer out of the threshold, it
// collects the segments and it ends the session of the peer. The peer waits
// for its cooldown before it may connect again.
func TestTheRuntimeIsolatesThePeerThatDoesNotMakeProgress(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	// The spool holds more than the budget of the log: the runtime does not
	// protect the primary database while the peer that does not make
	// progress is isolated.
	cfg.Spool.MaxBytes = 1 << 20
	// The periodic work of the driver writes the frames that the capture
	// acknowledged back: the frames of the generation that is alive stay
	// below the budget of the driver.
	d, _ := newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(512<<10),
		driver.WithReclaimTimeout(50*time.Millisecond),
	)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The healthy peer applies the stream.
	healthy := &peerSink{epoch: epoch, limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", healthy, addr)
	// The second peer takes the baseline and goes away: it holds the
	// threshold of the collection back and it does not make progress any
	// more.
	stop, _ := startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	stop()

	// The business writes until the spool is full: the segments of the spool
	// stay on the disk because the peer that is gone holds the threshold
	// back.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	for range 500 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if src.Stats().SpoolFull {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !src.Stats().SpoolFull {
		t.Fatalf("the spool is not full: %+v", src.Stats().Spool)
	}

	// The peer that does not make progress is isolated: it does not hold the
	// threshold back any more.
	if !waitForIn(t, 30*time.Second, func() bool {
		st, ok := peerOf(src.Stats(), "peer-2")
		return ok && st.Isolated
	}) {
		t.Fatalf("the runtime did not isolate the peer: %+v", src.Stats().Peers)
	}
	st, _ := peerOf(src.Stats(), "peer-2")
	if st.CooldownUntil.Before(time.Now()) {
		t.Errorf("the cooldown of the peer is over: %v", st.CooldownUntil)
	}
	if st.CooldownStreak != 1 {
		t.Errorf("the peer was isolated %d times, want 1", st.CooldownStreak)
	}
	// The healthy peer is not isolated and the stream is not broken: the
	// epoch of the stream does not change.
	healthyStat, _ := peerOf(src.Stats(), "peer-1")
	if healthyStat.Isolated {
		t.Errorf("the runtime isolated the healthy peer: %+v", healthyStat)
	}
	if src.Stats().Spool.Epoch != epoch {
		t.Errorf("the epoch of the spool is %d, want %d", src.Stats().Spool.Epoch, epoch)
	}

	// The peer that comes back right away does not get around its cooldown.
	sink := &peerSink{epoch: epoch, limit: math.MaxUint64}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	if !waitFor(t, func() bool {
		err := src.proto.LastError()
		return err != nil && strings.Contains(err.Error(), "isolated")
	}) {
		t.Fatalf("the source did not refuse the isolated peer: %v", src.proto.LastError())
	}
	if sink.hasBaseline() {
		t.Error("the isolated peer took a baseline")
	}
}

// TestTheRuntimeLiftsTheProtectionWhenTheDatabaseIsOutOfTheDanger checks
// that the runtime lifts the protection and lets a peer probe the stream.
//
// The driver writes the frames of the log back once it has no consumer: the
// live frames fall below the recovery level and the runtime lets a peer take
// a new baseline. The protection is lifted when the peer caught up.
func TestTheRuntimeLiftsTheProtectionWhenTheDatabaseIsOutOfTheDanger(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := newTestDriverWith(t, dir, driver.WithWALMaxBytes(abandonWALMaxBytes))
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	stop()

	writeUntilProtected(t, src, d)

	db := sql.OpenDB(d.Connector())
	defer db.Close()

	// The cooldown is over: the test does not wait for it.
	src.protectMu.Lock()
	src.protection.nextProbeAt = time.Time{}
	src.protectMu.Unlock()

	// The business keeps writing: the driver writes the frames of the log
	// back once it has no consumer and the next write starts a new
	// generation of the log.
	stopWriting := make(chan struct{})
	defer close(stopWriting)
	go func() {
		for {
			select {
			case <-stopWriting:
				return
			default:
			}
			if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// The live frames of the log fall below the recovery level: the driver
	// writes them back once it has no consumer.
	if !waitForIn(t, 30*time.Second, func() bool {
		return src.logPressure() < src.recoveryLevel()
	}) {
		t.Fatalf("the log still holds %d bytes: %+v", src.logPressure(), src.drv.Stats())
	}

	// One peer probes the stream: it takes a new baseline and the protection
	// is lifted.
	sink := &peerSink{epoch: src.Stats().Spool.Epoch, limit: math.MaxUint64}
	startTestPeer(t, cfg, "peer-2", sink, addr)
	if !waitFor(t, func() bool { return sink.hasBaseline() }) {
		t.Fatalf("the peer did not take a baseline: %+v", src.Stats())
	}
	if !waitFor(t, func() bool { return !src.Stats().Protected }) {
		t.Fatalf("the runtime did not lift the protection: %+v", src.Stats())
	}
	st := src.Stats()
	if st.ProtectionCount != 1 {
		t.Errorf("the runtime protected the primary database %d times, want 1", st.ProtectionCount)
	}
	if st.RecoveredAt.IsZero() {
		t.Error("the runtime does not report when it lifted the protection")
	}
}

// TestTheCollectionHoldsTheBaselineOfTheSnapshotThatIsOnTheWire checks that
// the segments below the baseline of a snapshot that is on the wire may be
// collected.
//
// The peer that downloads a baseline does not hold the threshold of the
// collection back: the snapshot holds the increments below its baseline. The
// boundary belongs to the session: it is not the acknowledgement of the peer
// and it is not written to the disk.
func TestTheCollectionHoldsTheBaselineOfTheSnapshotThatIsOnTheWire(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The first peer takes the baseline and goes away: the anchor of the
	// chain is released with it.
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	for i := range 5 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src.Stats().CapturedSeq)
	}
	// The peer applied the stream: it does not hold the threshold of the
	// collection back.
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		if err != nil {
			return false
		}
		for _, a := range acks {
			if a.ID == "peer-1" && a.Seq > 0 {
				return true
			}
		}
		return false
	}) {
		t.Fatal("the spool does not know the acknowledgement of the peer")
	}
	stop()

	// The second peer asks for a baseline: the transfer stands still.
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

	// The boundary of the session is the baseline of the snapshot: the
	// segments below it may be collected.
	var sessions []protocol.SnapshotSession
	if !waitFor(t, func() bool {
		sessions = sessions[:0]
		for _, sess := range src.proto.SnapshotSessions() {
			if sess.PeerID == "peer-2" {
				sessions = append(sessions, sess)
			}
		}
		return len(sessions) == 8
	}) {
		t.Fatalf("the source has %d sessions of peer-2 that transfer a snapshot, want 8: %+v", len(sessions), src.proto.SnapshotSessions())
	}
	for _, sess := range sessions {
		if sess.Lanes != 8 {
			t.Errorf("the session names %d lanes, want 8", sess.Lanes)
		}
	}
	baseline := sessions[0].BaselineSeq
	if baseline == 0 {
		t.Fatalf("the baseline of the snapshot is %d, want some", baseline)
	}
	acks, err := src.sp.PeerAcks()
	if err != nil {
		t.Fatalf("the acknowledgements of the spool: %v", err)
	}
	threshold := src.gcThreshold(src.sp.Epoch(), acks)
	if threshold == 0 {
		t.Errorf("the threshold of the collection is 0, want the baseline %d of the snapshot", baseline)
	}
}

// slowSink is a sink that does not take the bytes of the snapshot at once.
//
// The transfer of the snapshot stands still while the test holds it back.
type slowSink struct {
	peerSink
	// begun is closed when the sink takes the snapshot.
	begun chan struct{}
	// release is closed when the sink takes the bytes.
	release chan struct{}
	once    sync.Once
}

// NeedsSnapshot reports that the sink has no baseline yet.
func (s *slowSink) NeedsSnapshot() bool { return true }

// BeginSnapshot starts the installation of the snapshot.
func (s *slowSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	s.once.Do(func() { close(s.begun) })
	w, err := s.peerSink.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		return nil, err
	}
	return &slowWriter{release: s.release, writer: w}, nil
}

// slowWriter holds the bytes of the snapshot until the test releases them.
type slowWriter struct {
	release chan struct{}
	writer  protocol.SnapshotWriter
}

// WriteAt holds the bytes of the snapshot until the test releases them.
func (w *slowWriter) WriteAt(p []byte, off int64) (int, error) {
	<-w.release
	return w.writer.WriteAt(p, off)
}

// Received returns the number of bytes every lane holds.
func (w *slowWriter) Received() []uint64 {
	return w.writer.Received()
}

// TestTheRuntimeThatRestartsAfterTheProtectionNeedsANewBaseline checks that
// the peers do not continue the stream of the segments that the protection
// gave up.
//
// The marker of the stream is gone: the runtime that comes up finds a stream
// that it may not continue. The peers take a new baseline and the stream
// continues after it.
func TestTheRuntimeThatRestartsAfterTheProtectionNeedsANewBaseline(t *testing.T) {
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
	stop()

	epoch := src.Stats().Spool.Epoch
	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	// The runtime stops: the marker of the stream of the segments is gone.
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close the driver: %v", err)
	}

	// The runtime and the driver start again on the same database and the
	// same spool.
	d2, _ := newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(abandonWALMaxBytes),
		driver.WithScanInterval(time.Hour),
	)
	cfg.Driver = d2

	src2, addr2 := startPeerAt(t, cfg)
	sink := &peerSink{epoch: streamEpoch(src2), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr2)
	if !waitFor(t, func() bool { return sink.hasBaseline() }) {
		t.Fatal("the peer did not take a new baseline")
	}

	// The stream continues after the new baseline.
	insert(t, d2, "later")
	if !waitFor(t, func() bool { return src2.Stats().CapturedSeq > 0 }) {
		t.Fatalf("the runtime captured %d transactions, want some", src2.Stats().CapturedSeq)
	}
}

// TestTheCopyOfAFullPeerDoesNotHoldTheThresholdOfTheCollection checks that a
// peer of the full mode does not hold the threshold of the collection back.
//
// A full peer takes a copy of the primary database: it consumes no segment of
// the stream. The copy that is on the wire may not keep the segments of the
// spool on the disk.
func TestTheCopyOfAFullPeerDoesNotHoldTheThresholdOfTheCollection(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer that consumes the stream acknowledges the increments.
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
	for i := range 5 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}
	if !waitFor(t, func() bool { return sink.appliedSeq() > 0 }) {
		t.Fatal("the peer did not apply the stream")
	}

	// The peer of the full mode takes a copy: the copy stands still while
	// the test holds it back.
	full := &fullSink{release: make(chan struct{}), begun: make(chan struct{})}
	defer close(full.release)
	startFullPeer(t, cfg, "peer-2", full, addr)
	if !waitFor(t, func() bool {
		select {
		case <-full.begun:
			return true
		default:
			return false
		}
	}) {
		t.Fatal("the peer did not start the copy")
	}

	// The peer that consumes the stream applies more increments while the
	// copy is on the wire.
	for i := range 5 {
		insert(t, d, fmt.Sprintf("later-%d", i))
	}
	if !waitFor(t, func() bool { return sink.appliedSeq() > 5 }) {
		t.Fatal("the peer did not apply the increments that follow the copy")
	}

	// The spool knows the acknowledgement of the peer that consumes the
	// stream.
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		if err != nil {
			return false
		}
		for _, a := range acks {
			if a.ID == "peer-1" && a.Seq >= sink.appliedSeq() {
				return true
			}
		}
		return false
	}) {
		t.Fatal("the spool does not know the acknowledgement of the peer")
	}

	// The copy holds the threshold of the collection back for nothing: the
	// segments that the peer acknowledged are collected.
	acks, err := src.sp.PeerAcks()
	if err != nil {
		t.Fatalf("the acknowledgements of the spool: %v", err)
	}
	threshold := src.gcThreshold(src.sp.Epoch(), acks)
	if threshold < sink.appliedSeq() {
		t.Errorf("the threshold of the collection is %d, want the %d the peer applied",
			threshold, sink.appliedSeq())
	}
}

// TestTheTransactionsThatDidNotFitAreWrittenOnce checks that the transactions
// that did not fit into the spool are written once.
//
// The capture, the collection and the watchdog of the primary database write
// them: a transaction that is written twice ends up in the stream twice.
func TestTheTransactionsThatDidNotFitAreWrittenOnce(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, _ := startPeerAt(t, cfg)

	// The transactions that did not fit into the spool.
	const n = 200
	txs := make([]spool.Tx, 0, n)
	for i := range n {
		txs = append(txs, testTx(uint64(i+1), 1))
	}
	src.setPending(txs, spool.ErrSpoolFull)

	// The capture, the collection and the watchdog write them at the same
	// time.
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := src.writePending(context.Background()); err != nil {
				t.Errorf("writePending: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if err := src.sp.Flush(context.Background()); err != nil {
		t.Fatalf("flush the spool: %v", err)
	}
	got := segmentTxs(t, cfg.Spool.Root)
	if len(got) != n {
		t.Fatalf("the spool holds %d transactions, want %d", len(got), n)
	}
	for i, tx := range got {
		if tx.Seq != uint64(i+1) {
			t.Fatalf("the transaction %d has the sequence number %d, want %d", i, tx.Seq, i+1)
		}
	}
}

// TestTheRuntimeProtectsThePrimaryDatabaseWhileASlowPeerDownloads checks
// that the runtime protects the primary database while a peer downloads a
// baseline that never arrives.
//
// The peer that downloads holds the threshold of the collection back: the
// segments of the spool stay on the disk and the spool fills up. The business
// keeps writing: the frames of the log that the spool does not hold grow to
// the budget of the driver. The runtime protects the primary database: the
// capture is closed, the peers are refused and the business keeps writing.
func TestTheRuntimeProtectsThePrimaryDatabaseWhileASlowPeerDownloads(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	// The limit of the spool is bigger than the limit of the log: the spool
	// fills up before the log of the primary database reaches its budget.
	cfg.Spool.MaxBytes = 1 << 20
	d, _ := newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(512<<10),
		driver.WithReclaimTimeout(50*time.Millisecond),
	)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	// The peer that consumes the stream applies the increments.
	fast := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", fast, addr)

	// The second peer downloads a baseline that never arrives: it holds the
	// threshold of the collection back.
	slow := &slowSink{peerSink: peerSink{limit: math.MaxUint64}, begun: make(chan struct{}), release: make(chan struct{})}
	defer close(slow.release)
	startTestPeer(t, cfg, "peer-2", slow, addr)
	if !waitFor(t, func() bool {
		select {
		case <-slow.begun:
			return true
		default:
			return false
		}
	}) {
		t.Fatalf("the peer did not start the download: %v, %+v", src.proto.LastError(), src.Stats())
	}

	// The business keeps writing: the spool fills up and the log of the
	// primary database grows past its budget.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	epoch := src.Stats().Spool.Epoch
	var peak int64
	var slowest time.Duration
	started := time.Now()
	deadline := time.Now().Add(30 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		write := time.Now()
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			// The business must not fail because of the relay.
			t.Fatalf("the business write failed: %v", err)
		}
		if took := time.Since(write); took > slowest {
			slowest = took
		}
		// The size of the log is read after every write: the driver reports
		// the state of its own log and it does not wait for the lock of the
		// spool. The log reaches its budget between two writes: a peak that
		// is read now and then is a peak that the test may miss.
		if live := d.Stats().WALLiveBytes; live > peak {
			peak = live
		}
		// The statistics of the runtime are read now and then: the read of
		// the state of the spool waits for the collection of the segments and
		// it slows the business down.
		if i%10 == 0 && src.Stats().Protected {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	waitForProtection(t, src, epoch)

	st := src.Stats()
	if !st.Protected {
		t.Fatalf("the runtime did not protect the primary database: %+v", st)
	}
	if st.Capturing {
		t.Error("the runtime captures while it protects the primary database")
	}
	// The log of the primary database reached the budget of the driver.
	if peak < 512<<10 {
		t.Errorf("the log of the primary database peaked at %d bytes, want at least the %d bytes of the budget",
			peak, 512<<10)
	}
	t.Logf("the log peaked at %d bytes, the protection took %v, the slowest write took %v",
		peak, time.Since(started), slowest)

	// The driver gives the space of the log back: the frames of the log are
	// written back into the database file and the next write reuses them.
	if !waitForIn(t, 30*time.Second, func() bool {
		return src.logPressure() < 512<<10
	}) {
		t.Errorf("the log of the primary database still holds %d bytes: %+v",
			src.logPressure(), src.drv.Stats())
	}

	// The business keeps writing while the relay is stopped.
	for range 10 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("the business write failed: %v", err)
		}
	}
	if got := rowCount(t, filepath.Join(dir, testDatabaseID)); got == 0 {
		t.Error("the primary database holds no rows")
	}
}

// TestTheRuntimeProtectsThePrimaryDatabaseWhenTheCaptureTrickles checks that
// the runtime protects the primary database when the capture frees a little
// space in every round.
//
// The peer applies the stream one transaction at a time: the collection frees
// the room of the segments that the peer applied and the capture takes a
// little space in every round. The business writes faster than the capture
// takes the frames of the log away: the frames that wait for the capture grow
// and the runtime protects the primary database.
//
// The sequence number of the spool moves in every round: the capture is not
// standing still and it does not keep up with the business all the same.
func TestTheRuntimeProtectsThePrimaryDatabaseWhenTheCaptureTrickles(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := abandonDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64, delay: 10 * time.Millisecond}
	startBaselinePeer(t, cfg, "peer-1", sink, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}

	// The business writes faster than the peer applies the stream: the
	// capture frees a little space in every round and the frames of the log
	// that wait for the capture grow.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	seen := map[uint64]bool{}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		seen[src.Stats().CapturedSeq] = true
		if src.Stats().Protected {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !src.Stats().Protected {
		t.Fatalf("the runtime did not protect the primary database: %+v", src.Stats())
	}
	// The capture published while the business wrote: the sequence number of
	// the spool moved and the runtime protected the primary database all the
	// same.
	if len(seen) < 3 {
		t.Errorf("the sequence number of the spool took %d values, want more than two: the capture did not move",
			len(seen))
	}
	if src.Stats().Capturing {
		t.Error("the source captures while it protects the primary database")
	}
}

// TestTheRuntimeProtectsThePrimaryDatabaseWhileTheSpoolIsBlocked checks that
// the protection does not wait for the spool.
//
// The sync of the spool blocks: the lock of the spool is held and the
// collection of the segments may not run. The runtime protects the primary
// database all the same: the admission is closed and the capture is closed
// before the cleanup of the stream of the segments begins.
func TestTheRuntimeProtectsThePrimaryDatabaseWhileTheSpoolIsBlocked(t *testing.T) {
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
	stop()

	// The sync of the spool blocks: the lock of the spool is held while the
	// business keeps writing.
	blocked := make(chan struct{})
	release := make(chan struct{})
	src.sp.SetSync(nil, func(path string) error {
		select {
		case <-blocked:
			<-release
		default:
		}
		return nil
	})
	t.Cleanup(func() { close(release) })
	close(blocked)

	// The business keeps writing: the log of the primary database grows past
	// its budget and the runtime protects it.
	//
	// The statistics of the runtime read the state of the spool and the lock
	// of the spool is held: the test reads the state of the protection.
	db := sql.OpenDB(d.Connector())
	defer db.Close()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		if isProtected(src) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !isProtected(src) {
		t.Fatal("the runtime did not protect the primary database")
	}
	// The capture is closed: the driver has no consumer and it writes the
	// frames of the log back into the database file. The cleanup of the
	// stream of the segments waits for the spool.
	if src.drv.Capturing() {
		t.Error("the source captures while it protects the primary database")
	}
}

// isProtected reports that the runtime protects the primary database.
//
// The statistics of the runtime read the state of the spool: the test reads
// the state of the protection alone when the lock of the spool is held.
func isProtected(src *Peer) bool {
	src.protectMu.Lock()
	defer src.protectMu.Unlock()
	return src.protection.active
}

// TestTheRuntimeProtectsThePrimaryDatabaseWhenTheBarrierFails checks that
// the runtime protects the primary database when the spool cannot make its
// increments durable.
//
// The sync of the spool fails: the capture appends the increments and it does
// not make them durable. The frames of the log that wait for the capture grow
// and the runtime protects the primary database: the capture is closed and
// the peers are refused.
func TestTheRuntimeProtectsThePrimaryDatabaseWhenTheBarrierFails(t *testing.T) {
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
	stop()

	// The barrier of the spool fails: the increments are not durable and the
	// capture does not acknowledge them.
	src.sp.SetSync(func(path string, f *os.File) error {
		return errors.New("the sync of the spool fails")
	}, nil)

	writeUntilProtected(t, src, d)
	if !waitFor(t, func() bool { return src.Stats().Protected && !src.Stats().Capturing }) {
		t.Fatalf("the runtime does not protect the primary database: %+v", src.Stats())
	}
}

// TestTheRuntimeDoesNotProtectThePrimaryDatabaseWhileAReaderHoldsTheLog
// checks that a reader of the primary database does not stop the relay.
//
// The reader holds the write-ahead log open: the frames of the log may not be
// written back and the log grows past its budget. The capture takes the
// frames of the log away all the same: the frames that wait for the capture
// stay few and the runtime does not protect the primary database.
func TestTheRuntimeDoesNotProtectThePrimaryDatabaseWhileAReaderHoldsTheLog(t *testing.T) {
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

	db := sql.OpenDB(d.Connector())
	defer db.Close()
	// The reader holds the log open: the frames of the log may not be written
	// back into the database file.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback()
	rows, err := tx.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !rows.Next() {
		t.Fatalf("the reader read no row: %v", err)
	}
	defer rows.Close()

	// The business keeps writing: the log grows past its budget and the
	// capture keeps up with it.
	for range 20 {
		if _, err := db.Exec("INSERT INTO t(v) VALUES('row')"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !waitFor(t, func() bool { return src.Stats().Driver.WALLiveBytes > abandonWALMaxBytes }) {
		t.Fatalf("the log of the primary database holds %d bytes, want more than the %d bytes of the budget",
			src.Stats().Driver.WALLiveBytes, abandonWALMaxBytes)
	}
	time.Sleep(200 * time.Millisecond)
	if st := src.Stats(); st.Protected {
		t.Errorf("the runtime protects the primary database while a reader holds the log: %+v", st)
	}
}

// TestTheProtectionRaisesTheEpochOfTheSpoolOnce checks that the protection
// does not raise the epoch of the spool again when the cleanup of the stream
// of the segments fails.
//
// The state of the stream cannot be written: the cleanup fails after the
// epoch was raised. The protection tries again and the epoch stays where it
// is: the peers that come back find the gap of the stream that is gone and
// they take a new baseline.
func TestTheProtectionRaisesTheEpochOfTheSpoolOnce(t *testing.T) {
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
	stop()

	epoch := src.Stats().Spool.Epoch
	// The state of the stream cannot be written: the cleanup of the stream
	// fails after the epoch was raised.
	state := filepath.Join(cfg.Spool.Root, testDatabaseID, "state")
	if err := os.Chmod(state, 0o555); err != nil {
		t.Fatalf("make the directory of the state read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(state, 0o755) })

	writeUntilProtected(t, src, d)
	if !waitFor(t, func() bool { return src.Stats().Spool.Epoch > epoch }) {
		t.Fatalf("the protection did not raise the epoch of the spool: %+v", src.Stats())
	}

	// The protection tries the cleanup again: the epoch of the spool does not
	// move a second time.
	time.Sleep(2 * time.Second)
	if got := src.Stats().Spool.Epoch; got != epoch+1 {
		t.Errorf("the epoch of the spool is %d, want %d", got, epoch+1)
	}
}

// TestTheRuntimeClosesTheCaptureWhenTheCleanupFails checks that the primary
// database is out of the reach of the relay even when the cleanup of the
// stream of the segments fails.
//
// The spool cannot empty itself: the reset of the spool fails. The protection
// does not depend on it: the capture is closed and the driver writes the
// frames of the log back into the database file.
func TestTheRuntimeClosesTheCaptureWhenTheCleanupFails(t *testing.T) {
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
	stop()

	// The spool cannot empty itself: the segments stay on the disk.
	segments := filepath.Join(cfg.Spool.Root, testDatabaseID, "segments")
	if err := os.Chmod(segments, 0o555); err != nil {
		t.Fatalf("make the directory of the segments read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(segments, 0o755) })

	writeUntilProtected(t, src, d)

	// The capture is closed: the driver has no consumer and it writes the
	// frames of the log back on its own. The WAL of the primary database does
	// not keep growing because the cleanup failed.
	if !waitFor(t, func() bool { return !src.Stats().Capturing }) {
		t.Fatalf("the runtime captures while it protects the primary database: %+v", src.Stats())
	}
	if !src.Stats().Protected {
		t.Errorf("the runtime does not report that it protects the primary database: %+v", src.Stats())
	}
}

// TestThePeerWithTheOldEpochIsResyncedAfterTheCrash checks that the peers do
// not continue the stream of the segments that the protection gave up.
//
// The runtime crashes: it does not close the stream of the segments and the
// marker of the stream is gone. The runtime that comes up finds a stream that
// it may not continue: the peer that holds the old epoch is told that it
// needs a new baseline.
func TestThePeerWithTheOldEpochIsResyncedAfterTheCrash(t *testing.T) {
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
	stop()

	epoch := src.Stats().Spool.Epoch
	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	// The runtime crashes: the stream of the segments is not closed and the
	// marker of the stream is gone.
	if err := d.Close(); err != nil {
		t.Fatalf("close the driver: %v", err)
	}

	// The runtime and the driver start again on the same database and the
	// same spool.
	d2, _ := newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(abandonWALMaxBytes),
		driver.WithScanInterval(time.Hour),
	)
	cfg.Driver = d2

	_, addr2 := startPeerAt(t, cfg)
	// The peer that holds the old epoch tries to continue the stream: it is
	// told that it needs a new baseline.
	_, errCh := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64, baselineTaken: true}, addr2)
	select {
	case err := <-errCh:
		if !errors.Is(err, protocol.ErrResyncRequired) {
			t.Fatalf("the peer ended with %v, want %v", err, protocol.ErrResyncRequired)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the peer did not hear that it needs a new baseline")
	}
}

// TestThePeerWithTheOldEpochIsResyncedAfterTheCrashDuringTheCleanup checks
// that the peers do not continue the stream of the segments when the runtime
// crashes while it gives the stream up.
//
// The state of the stream cannot be written: the cleanup fails after the epoch
// was raised and the state of the spool on the disk still names the old
// stream. The runtime crashes: the stream of the segments is not closed. The
// runtime that comes up finds a stream that it may not continue: the peer that
// holds the old epoch is told that it needs a new baseline and the epoch of
// the spool is raised once and not twice.
func TestThePeerWithTheOldEpochIsResyncedAfterTheCrashDuringTheCleanup(t *testing.T) {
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
	stop()

	epoch := src.Stats().Spool.Epoch
	// The state of the stream cannot be written: the cleanup of the stream
	// fails after the epoch was raised.
	state := filepath.Join(cfg.Spool.Root, testDatabaseID, "state")
	src.sp.SetSync(func(path string, f *os.File) error {
		if strings.HasPrefix(path, state+string(filepath.Separator)) {
			return errors.New("the state of the stream cannot be written")
		}
		return nil
	}, nil)

	writeUntilProtected(t, src, d)
	if !waitFor(t, func() bool { return src.Stats().Spool.Epoch > epoch }) {
		t.Fatalf("the protection did not raise the epoch of the spool: %+v", src.Stats())
	}

	// The runtime crashes while it gives the stream up: the cleanup did not
	// finish and the state of the stream is not on the disk.
	src.cancel()
	if err := d.Close(); err != nil {
		t.Fatalf("close the driver: %v", err)
	}
	// The disk works again: the runtime that comes up writes the state of the
	// stream.
	src.sp.SetSync(nil, nil)

	// The runtime and the driver start again on the same database and the
	// same spool.
	d2, _ := newTestDriverWith(t, dir,
		driver.WithWALMaxBytes(abandonWALMaxBytes),
		driver.WithScanInterval(time.Hour),
	)
	cfg.Driver = d2

	src2, addr2 := startPeerAt(t, cfg)
	// The epoch of the spool is raised once: the crash did not raise it a
	// second time.
	if got := src2.Stats().Spool.Epoch; got != epoch+1 {
		t.Errorf("the epoch of the spool is %d, want %d", got, epoch+1)
	}
	// The peer that holds the old epoch tries to continue the stream: it is
	// told that it needs a new baseline.
	_, errCh := startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64, baselineTaken: true}, addr2)
	select {
	case err := <-errCh:
		if !errors.Is(err, protocol.ErrResyncRequired) {
			t.Fatalf("the peer ended with %v, want %v", err, protocol.ErrResyncRequired)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the peer did not hear that it needs a new baseline")
	}
}

// TestTheProbeOfTheStreamGivesUpWhenTheBaselineIsSlow checks that the
// runtime gives the probe up when the peer does not take the baseline in time.
//
// The peer that probes the stream downloads a baseline that takes longer than
// the window of the probe. The runtime closes the session of the peer: it may
// not work on the epoch whose capture was closed.
func TestTheProbeOfTheStreamGivesUpWhenTheBaselineIsSlow(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	// The periodic work of the driver writes the frames of the log back: the
	// pressure of the log falls and the runtime recovers.
	d, _ := newTestDriverWith(t, dir, driver.WithWALMaxBytes(abandonWALMaxBytes))
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	stop()

	epoch := src.Stats().Spool.Epoch
	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	// The cooldown is over: the test does not wait for it.
	src.protectMu.Lock()
	src.protection.nextProbeAt = time.Time{}
	src.protectMu.Unlock()

	// The runtime lets a peer probe the stream.
	if !waitFor(t, func() bool {
		src.protectMu.Lock()
		defer src.protectMu.Unlock()
		return src.protection.probeGranted
	}) {
		t.Fatalf("the runtime did not let a peer probe the stream: %+v", src.Stats())
	}

	// The peer that probes the stream downloads a baseline that never
	// arrives.
	slow := &slowSink{peerSink: peerSink{limit: math.MaxUint64}, begun: make(chan struct{}), release: make(chan struct{})}
	defer close(slow.release)
	startTestPeer(t, cfg, "peer-2", slow, addr)
	// The peer that probes the stream comes back: the source refuses it until
	// the probe is granted.
	if !waitForIn(t, 60*time.Second, func() bool {
		select {
		case <-slow.begun:
			return true
		default:
			return false
		}
	}) {
		t.Fatal("the peer did not start the download")
	}

	// The probe gives up: the protection holds and the session of the peer
	// ends.
	if !waitForIn(t, 90*time.Second, func() bool {
		st := src.Stats()
		return st.Protected && !st.Connected
	}) {
		t.Fatalf("the runtime did not give the probe up: %+v", src.Stats())
	}
}

// TestThePauseOfTheOperatorHoldsWhileTheProtectionRecovers checks that the
// automatic recovery does not lift the pause of the operator.
//
// The runtime is paused: the peers are refused. The protection lifts itself
// while the pause holds: the peers stay refused.
func TestThePauseOfTheOperatorHoldsWhileTheProtectionRecovers(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	// The periodic work of the driver writes the frames of the log back: the
	// pressure of the log falls and the runtime recovers.
	d, _ := newTestDriverWith(t, dir, driver.WithWALMaxBytes(abandonWALMaxBytes))
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	stop()

	epoch := src.Stats().Spool.Epoch
	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	// The operator pauses the peers while the protection holds.
	if err := src.PausePeers(context.Background()); err != nil {
		t.Fatalf("pause the peers: %v", err)
	}

	// The cooldown is over: the test does not wait for it.
	src.protectMu.Lock()
	src.protection.nextProbeAt = time.Time{}
	src.protectMu.Unlock()

	// The recovery of the protection runs: it lets a peer probe the stream.
	if !waitFor(t, func() bool {
		src.protectMu.Lock()
		defer src.protectMu.Unlock()
		return src.protection.probeGranted
	}) {
		t.Fatal("the runtime did not recover")
	}

	// The recovery does not lift the pause of the operator: the peers stay
	// refused.
	if !src.Stats().Paused {
		t.Errorf("the runtime lifted the pause of the operator: %+v", src.Stats())
	}
	sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
	startTestPeer(t, cfg, "peer-3", sink, addr)
	time.Sleep(500 * time.Millisecond)
	if sink.hasBaseline() {
		t.Error("the peer took a baseline while the operator paused the peers")
	}
}

// TestTheProbeOfTheStreamGoesToOnePeerOnly checks that one peer holds the
// probe of the stream.
//
// The probe is claimed when the peer asks for a baseline: the claim is atomic
// and the peers that ask at the same time do not share it. The peer that
// holds it proves that the relay works again.
func TestTheProbeOfTheStreamGoesToOnePeerOnly(t *testing.T) {
	dir := t.TempDir()
	cfg := abandonConfig(t, dir)
	d, _ := newTestDriverWith(t, dir, driver.WithWALMaxBytes(abandonWALMaxBytes))
	cfg.Driver = d
	createTable(t, d)

	src, addr := startPeerAt(t, cfg)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return src.Stats().Capturing }) {
		t.Fatal("the peer did not start the capture")
	}
	stop()

	epoch := src.Stats().Spool.Epoch
	writeUntilProtected(t, src, d)
	waitForProtection(t, src, epoch)

	// The cooldown is over: the test does not wait for it.
	src.protectMu.Lock()
	src.protection.nextProbeAt = time.Time{}
	src.protectMu.Unlock()
	if !waitFor(t, func() bool {
		src.protectMu.Lock()
		defer src.protectMu.Unlock()
		return src.protection.probeGranted
	}) {
		t.Fatal("the runtime did not let a peer probe the stream")
	}

	// The peers ask for a baseline at the same time: the probe goes to one of
	// them.
	var wg sync.WaitGroup
	start := make(chan struct{})
	granted := make(chan bool, 2)
	for _, id := range []string{"peer-2", "peer-3"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			sink := &peerSink{epoch: streamEpoch(src), limit: math.MaxUint64}
			stop, _ := startTestPeer(t, cfg, id, sink, addr)
			defer stop()
			<-start
			if waitFor(t, func() bool { return sink.hasBaseline() }) {
				granted <- true
				return
			}
			granted <- false
		}(id)
	}
	close(start)
	wg.Wait()
	close(granted)

	got := 0
	for ok := range granted {
		if ok {
			got++
		}
	}
	if got != 1 {
		t.Errorf("%d peers took a baseline, want one", got)
	}
}

// TestTheIsolationGivesUpTheStreamWhenATransactionDoesNotFit checks that the
// stream is given up when the isolation retries a transaction that does not
// fit into the spool.
//
// The transactions A, B and C wait for the spool. A fits into it, B is bigger
// than the whole spool and C fits into it as well. B leaves a hole in the
// stream: the runtime gives the stream up instead of continuing it.
func TestTheIsolationGivesUpTheStreamWhenATransactionDoesNotFit(t *testing.T) {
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
	stop()

	epoch := src.Stats().Spool.Epoch
	// The transactions that wait for the spool: A fits into it, B does not fit
	// into it at all and C fits into it.
	src.setPending([]spool.Tx{testTx(1, 1), testTx(2, 32), testTx(3, 1)}, spool.ErrSpoolFull)

	// The isolation retries the pending: B does not fit into the spool.
	src.isolatePeer(context.Background(), "peer-1")

	// The stream has a hole: the runtime gives it up.
	if !waitFor(t, func() bool { return src.Stats().Abandons > 0 }) {
		t.Fatalf("the runtime did not give the stream up: %+v", src.Stats())
	}
	if src.Stats().Spool.Epoch == epoch {
		t.Errorf("the epoch of the spool is %d, want more than %d", src.Stats().Spool.Epoch, epoch)
	}
	if !src.Stats().SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
}
