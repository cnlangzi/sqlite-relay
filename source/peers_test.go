package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// peerSink is the sink of a peer that connects to the runtime.
//
// The sink applies the transactions up to its limit and fails the ones that
// come after it. A peer whose sink fails does not move: it stays behind the
// other peers.
//
// The sink has no baseline when it connects: it asks the source for one and
// the capture of the runtime starts.
type peerSink struct {
	mu      sync.Mutex
	applied uint64
	epoch   uint64
	// limit is the highest sequence number the sink applies. A limit of
	// zero fails every transaction.
	limit uint64
	// baselineTaken reports that the sink holds the baseline of the stream.
	baselineTaken bool
	// commits counts the baselines the sink installed.
	commits int
	// meta is the manifest of the baseline the sink took.
	meta protocol.SnapshotMeta
	// data holds the bytes of the baseline the sink took.
	data []byte
	// lanes is the number of the lanes of the snapshot.
	lanes int
	// received is the number of bytes every lane holds.
	received []uint64
	// delay is the time the sink takes for every transaction of the stream.
	// A sink with a delay holds the threshold of the collection back: it
	// applies the transactions one at a time.
	delay time.Duration
}

// Apply applies a transaction of the stream.
func (s *peerSink) Apply(ctx context.Context, tx segment.Tx) error {
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx.Seq > s.limit {
		return errors.New("the sink does not accept the transaction")
	}
	s.applied = tx.Seq
	return nil
}

// AppliedSeq returns the sequence number the sink applied.
func (s *peerSink) AppliedSeq(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied, nil
}

// Epoch returns the generation of the stream the sink is part of.
func (s *peerSink) Epoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.epoch
}

// NeedsSnapshot reports that the sink has no baseline yet.
func (s *peerSink) NeedsSnapshot() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.baselineTaken
}

// ResumeSnapshot returns the partial snapshot of the sink.
func (s *peerSink) ResumeSnapshot() (protocol.SnapshotResume, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.meta.Bytes == 0 || s.baselineTaken || s.lanes == 0 || len(s.received) != s.lanes {
		return protocol.SnapshotResume{}, false
	}
	return protocol.SnapshotResume{
		Meta:     s.meta,
		Lanes:    s.lanes,
		Received: append([]uint64(nil), s.received...),
	}, true
}

// BeginSnapshot starts the installation of the baseline.
func (s *peerSink) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cont := s.meta == meta && s.lanes == lanes && len(s.received) == lanes &&
		uint64(len(s.data)) == meta.Bytes && !s.baselineTaken
	if !cont {
		s.data = make([]byte, meta.Bytes)
		s.received = make([]uint64, lanes)
	}
	s.meta = meta
	s.lanes = lanes
	return &peerSnapshotWriter{sink: s}, nil
}

// writeAt writes the bytes of the snapshot at their offset.
func (s *peerSink) writeAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if off < 0 || uint64(off)+uint64(len(p)) > uint64(len(s.data)) {
		return 0, fmt.Errorf("the write at %d does not fit the snapshot", off)
	}
	copy(s.data[off:], p)
	pos := uint64(off)
	end := pos + uint64(len(p))
	for lane := range s.lanes {
		start, laneEnd := snapshotLaneRangeForTest(s.meta.Bytes, lane, s.lanes)
		if laneEnd <= pos || start >= end {
			continue
		}
		from := pos
		if start > from {
			from = start
		}
		to := end
		if laneEnd < to {
			to = laneEnd
		}
		if to > from {
			s.received[lane] += to - from
		}
	}
	return len(p), nil
}

// receivedCounts returns the number of bytes every lane holds.
func (s *peerSink) receivedCounts() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.received...)
}

// CommitSnapshot finishes the installation of the baseline.
func (s *peerSink) CommitSnapshot(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commits++
	s.baselineTaken = true
	s.applied = s.meta.BaselineSeq
	s.epoch = s.meta.Epoch
	return nil
}

// peerSnapshotWriter writes the bytes of a snapshot into a peerSink.
type peerSnapshotWriter struct {
	sink *peerSink
}

// WriteAt writes the bytes of the snapshot at their offset.
func (w *peerSnapshotWriter) WriteAt(p []byte, off int64) (int, error) {
	return w.sink.writeAt(p, off)
}

// Received returns the number of bytes every lane holds.
func (w *peerSnapshotWriter) Received() []uint64 {
	return w.sink.receivedCounts()
}

// snapshotLaneRangeForTest returns the range of a lane of a snapshot.
func snapshotLaneRangeForTest(bytes uint64, lane, lanes int) (uint64, uint64) {
	start := bytes * uint64(lane) / uint64(lanes)
	end := bytes * uint64(lane+1) / uint64(lanes)
	return start, end
}

// appliedSeq returns the sequence number the sink applied.
func (s *peerSink) appliedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// baseline returns the bytes of the baseline the sink took.
func (s *peerSink) baseline() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.data...)
}

// hasBaseline reports whether the sink holds the baseline of the stream.
func (s *peerSink) hasBaseline() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.baselineTaken
}

// startTestPeer opens a peer that connects to the runtime.
//
// The returned function stops the peer and the returned channel holds the
// error the peer ended with.
func startTestPeer(t *testing.T, cfg Config, peerID string, sink protocol.SegmentSink, addr string) (func(), <-chan error) {
	t.Helper()
	pcfg := cfg.Protocol
	pcfg.PeerID = peerID
	p, err := protocol.NewPeer(pcfg, sink)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() { errCh <- p.Run(ctx, addr) }()
	return func() { cancel() }, errCh
}

// startBaselinePeer opens a peer that takes the baseline of the stream.
//
// The test waits until the peer holds the baseline: the transactions that are
// committed after it enter the stream.
func startBaselinePeer(t *testing.T, cfg Config, peerID string, sink *peerSink, addr string) (func(), <-chan error) {
	t.Helper()
	stop, errCh := startTestPeer(t, cfg, peerID, sink, addr)
	if !waitFor(t, sink.hasBaseline) {
		t.Fatalf("the peer %s did not take the baseline", peerID)
	}
	return stop, errCh
}

// peerOf returns the state of a peer in the statistics of the runtime.
func peerOf(st Stats, id string) (PeerStat, bool) {
	for _, peer := range st.Peers {
		if peer.ID == id {
			return peer, true
		}
	}
	return PeerStat{}, false
}

// TestTheRuntimeServesSeveralPeers checks that the runtime serves the peers
// that connect at the same time and that it keeps the acknowledgement of
// every peer apart.
func TestTheRuntimeServesSeveralPeers(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	first := &peerSink{epoch: epoch, limit: math.MaxUint64}
	second := &peerSink{epoch: epoch, limit: math.MaxUint64}
	startBaselinePeer(t, cfg, "peer-1", first, addr)
	startBaselinePeer(t, cfg, "peer-2", second, addr)
	createTable(t, d)
	insert(t, d, "a")
	insert(t, d, "b")

	// The peers applied the increments of the stream.
	if !waitFor(t, func() bool {
		st := src.Stats()
		return len(st.Peers) == 2 && st.PeerSeq == st.CapturedSeq && st.CapturedSeq > 0
	}) {
		t.Fatalf("the peers applied %+v, want every peer at the captured sequence number", src.Stats().Peers)
	}

	// The acknowledgement of every peer is in the file of the peer.
	peers := filepath.Join(dir, "spool", testDatabaseID, "peers")
	for _, id := range []string{"peer-1", "peer-2"} {
		path := filepath.Join(peers, id+".ack")
		if !waitFor(t, func() bool {
			_, err := os.Stat(path)
			return err == nil
		}) {
			t.Errorf("the acknowledgement of %s is missing", id)
		}
	}
}

// TestTheStatsShowThePeers checks that the statistics of the runtime name
// every peer and tell how far each of them is.
func TestTheStatsShowThePeers(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	first := &peerSink{epoch: epoch, limit: math.MaxUint64}
	second := &peerSink{epoch: epoch, limit: 1}
	startBaselinePeer(t, cfg, "peer-1", first, addr)
	startBaselinePeer(t, cfg, "peer-2", second, addr)
	createTable(t, d)
	insert(t, d, "a")
	insert(t, d, "b")

	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok1 := peerOf(st, "peer-1")
		_, ok2 := peerOf(st, "peer-2")
		return ok1 && ok2 && st.CapturedSeq > 0 && one.AppliedSeq == st.CapturedSeq
	}) {
		t.Fatalf("the statistics do not name the peers: %+v", src.Stats().Peers)
	}

	st := src.Stats()
	if len(st.Peers) != 2 {
		t.Fatalf("the statistics name %d peers, want 2", len(st.Peers))
	}
	// The peer that applies everything is at the end of the stream, the
	// other one is behind.
	one, _ := peerOf(st, "peer-1")
	two, _ := peerOf(st, "peer-2")
	if one.AppliedSeq != st.CapturedSeq {
		t.Errorf("the first peer applied %d transactions, want %d", one.AppliedSeq, st.CapturedSeq)
	}
	if two.AppliedSeq >= one.AppliedSeq {
		t.Errorf("the second peer applied %d transactions, want less than %d", two.AppliedSeq, one.AppliedSeq)
	}
	if one.LastAck.IsZero() || two.LastAck.IsZero() {
		t.Errorf("the statistics hold no time of the last acknowledgement: %+v", st.Peers)
	}
	if one.LagSeq != 0 {
		t.Errorf("the first peer lags %d transactions, want 0", one.LagSeq)
	}
	if two.LagSeq != st.CapturedSeq-two.AppliedSeq {
		t.Errorf("the second peer lags %d transactions, want %d", two.LagSeq, st.CapturedSeq-two.AppliedSeq)
	}
}

// TestTheStatsShowTheUnacknowledgedVolumeOfThePeers checks that the
// statistics tell what every peer did not collect: the segments it did not
// apply, their bytes and the age of the oldest one.
func TestTheStatsShowTheUnacknowledgedVolumeOfThePeers(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// Every transaction is a segment of its own.
	cfg.Spool.SegmentMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The first peer applies the whole stream, the second one stops after
	// the first transaction.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: epoch, limit: 1}, addr)
	createTable(t, d)
	insert(t, d, "a")
	insert(t, d, "b")

	// The spool keeps the segments that the second peer did not apply: the
	// volume of the stream is the volume of that peer.
	if !waitFor(t, func() bool {
		st := src.Stats()
		one, ok1 := peerOf(st, "peer-1")
		two, ok2 := peerOf(st, "peer-2")
		return ok1 && ok2 && st.CapturedSeq > 0 && one.AppliedSeq == st.CapturedSeq &&
			two.UnackedSegments == st.Spool.UnackedSegments &&
			two.UnackedBytes == st.Spool.UnackedBytes &&
			two.UnackedAge > 0
	}) {
		t.Fatalf("the statistics do not show the volume of the peer that is behind: %+v", src.Stats().Peers)
	}

	st := src.Stats()
	one, _ := peerOf(st, "peer-1")
	two, _ := peerOf(st, "peer-2")
	// The peer that applied the whole stream has nothing left to collect.
	if one.UnackedSegments != 0 || one.UnackedBytes != 0 || one.UnackedAge != 0 {
		t.Errorf("the peer that kept up holds %d segments, %d bytes and an age of %v, want nothing",
			one.UnackedSegments, one.UnackedBytes, one.UnackedAge)
	}
	// The number of the events the peer did not apply is still exact.
	if two.LagSeq != st.CapturedSeq-two.AppliedSeq {
		t.Errorf("the peer that is behind lags %d transactions, want %d",
			two.LagSeq, st.CapturedSeq-two.AppliedSeq)
	}
}

// TestTheStatsCountTheVolumeOfTheReleasedPeerAsALowerBound checks that the
// volume of a peer that was released is a lower bound: the segments it
// missed may have been collected already, the events it missed are still
// counted.
func TestTheStatsCountTheVolumeOfTheReleasedPeerAsALowerBound(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool warns about every byte it holds.
	cfg.Spool.WarnBytes = 1
	// Every transaction is a segment of its own: the collection may remove
	// the segments one by one.
	cfg.Spool.SegmentMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The first peer keeps up, the second one applies nothing.
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	startBaselinePeer(t, cfg, "peer-2", &peerSink{epoch: epoch}, addr)
	createTable(t, d)
	for i := range 4 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	// The peer that is behind is released and the segments it missed are
	// collected: they do not hold the stream back any more.
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-2")
		return ok && peer.Released && peer.UnackedSegments == 0
	}) {
		t.Fatalf("the peer that was released still holds segments: %+v", src.Stats().Peers)
	}
	st := src.Stats()
	peer, _ := peerOf(st, "peer-2")
	// The events the peer missed are still counted: they are gone from the
	// disk, they are not gone from the stream.
	if peer.LagSeq != st.CapturedSeq-peer.AppliedSeq || peer.LagSeq == 0 {
		t.Errorf("the peer that was released lags %d transactions, want the %d it missed",
			peer.LagSeq, st.CapturedSeq-peer.AppliedSeq)
	}
}

// TestTheRuntimeReleasesThePeerThatIsBehind checks that the runtime lets a
// peer that is behind go when the spool grows too large and that the peer
// has to take a new baseline when it comes back.
func TestTheRuntimeReleasesThePeerThatIsBehind(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool warns about every byte it holds.
	cfg.Spool.WarnBytes = 1
	// Every transaction is a segment of its own: the collection may remove
	// the segments one by one.
	cfg.Spool.SegmentMaxBytes = 1
	// The peer that comes back opens the connection again right away.
	cfg.Protocol.BackoffMin = 50 * time.Millisecond
	cfg.Protocol.BackoffMax = 100 * time.Millisecond
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The first peer applies the first segment and fails on the next one.
	first := &peerSink{epoch: epoch, limit: 1}
	// The second peer applies nothing.
	second := &peerSink{epoch: epoch}
	startBaselinePeer(t, cfg, "peer-1", first, addr)
	_, errCh := startBaselinePeer(t, cfg, "peer-2", second, addr)
	createTable(t, d)
	for i := range 4 {
		insert(t, d, fmt.Sprintf("row-%d", i))
	}

	// The peer that is behind does not hold the segments of the spool for
	// ever: it is released.
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-2")
		return ok && peer.Released
	}) {
		t.Fatalf("the runtime did not release the peer that was behind: %+v", src.Stats().Peers)
	}
	// The peer that keeps up is not released.
	if peer, ok := peerOf(src.Stats(), "peer-1"); ok && peer.Released {
		t.Errorf("the runtime released the peer that kept up: %+v", peer)
	}

	// The peer that was released missed the segments of the stream: it gets
	// a new baseline when it comes back.
	select {
	case err := <-errCh:
		if !errors.Is(err, protocol.ErrResyncRequired) {
			t.Fatalf("the peer ended with %v, want %v", err, protocol.ErrResyncRequired)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the peer did not get a new baseline")
	}
}

// TestTheRuntimeKeepsTheAcknowledgementsOfThePeersAfterARestart checks that
// the acknowledgements of the peers are read back when the runtime starts
// again.
func TestTheRuntimeKeepsTheAcknowledgementsOfThePeersAfterARestart(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the stream: %+v", src.Stats().Peers)
	}
	// The runtime stops: the acknowledgement of the peer is on the disk and
	// nothing writes it any more.
	src.Close()

	path := filepath.Join(dir, "spool", testDatabaseID, "peers", "peer-1.ack")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the acknowledgement: %v", err)
	}
	var before struct {
		Seq uint64 `json:"seq"`
	}
	if err := json.Unmarshal(b, &before); err != nil {
		t.Fatalf("the acknowledgement is not a complete file: %v", err)
	}
	if before.Seq == 0 {
		t.Fatal("the acknowledgement of the peer is empty")
	}

	// The runtime starts again on the same spool.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	again, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { again.Close() })

	acks, err := again.sp.PeerAcks()
	if err != nil {
		t.Fatalf("PeerAcks: %v", err)
	}
	if len(acks) != 1 || acks[0].ID != "peer-1" || acks[0].Seq != before.Seq {
		t.Errorf("the acknowledgements are %+v, want peer-1 at %d", acks, before.Seq)
	}
	st := again.Stats()
	if st.PeerSeq != before.Seq {
		t.Errorf("the threshold is %d after the restart, want %d", st.PeerSeq, before.Seq)
	}
	peer, ok := peerOf(st, "peer-1")
	if !ok {
		t.Fatalf("the statistics do not name the peer: %+v", st.Peers)
	}
	if peer.AppliedSeq != before.Seq {
		t.Errorf("the peer applied %d transactions after the restart, want %d", peer.AppliedSeq, before.Seq)
	}
}

// TestTheStatsTellThePeersThatAreOnTheLine checks that the statistics of the
// runtime tell which peers are on the line and that a peer that goes away
// keeps the acknowledgement it sent last.
func TestTheStatsTellThePeersThatAreOnTheLine(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")

	// The peer applied the stream and it is on the line.
	if !waitFor(t, func() bool {
		st := src.Stats()
		peer, ok := peerOf(st, "peer-1")
		return ok && peer.Connected && st.CapturedSeq > 0 && peer.AppliedSeq == st.CapturedSeq
	}) {
		t.Fatalf("the statistics do not show the peer on the line: %+v", src.Stats().Peers)
	}
	if !src.Stats().Connected {
		t.Errorf("the runtime is not connected while a peer is on the line: %+v", src.Stats().Peers)
	}
	before, _ := peerOf(src.Stats(), "peer-1")

	// The peer goes away: it is not on the line any more and it keeps the
	// acknowledgement it sent last.
	stop()
	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-1")
		return ok && !peer.Connected
	}) {
		t.Fatalf("the statistics still show the peer on the line: %+v", src.Stats().Peers)
	}
	if src.Stats().Connected {
		t.Errorf("the runtime is connected while no peer is on the line: %+v", src.Stats().Peers)
	}
	after, _ := peerOf(src.Stats(), "peer-1")
	if !after.LastAck.Equal(before.LastAck) {
		t.Errorf("the last acknowledgement of the peer is %v, want %v", after.LastAck, before.LastAck)
	}
	if after.Lag <= before.Lag {
		t.Errorf("the lag of the peer is %v, want more than %v", after.Lag, before.Lag)
	}
}

// TestTheStatsShowThePeerThatDidNotAcknowledgeYet checks that a peer that
// connected shows up in the statistics as soon as its handshake is over, even
// when it did not acknowledge anything yet.
func TestTheStatsShowThePeerThatDidNotAcknowledgeYet(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	// The peer tells the source that it applied the first transactions of
	// the stream. It has none to apply: it does not acknowledge anything.
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, applied: 7, limit: math.MaxUint64, baselineTaken: true}, addr)

	if !waitFor(t, func() bool {
		peer, ok := peerOf(src.Stats(), "peer-1")
		return ok && peer.Connected
	}) {
		t.Fatalf("the statistics do not show the peer on the line: %+v", src.Stats().Peers)
	}
	peer, _ := peerOf(src.Stats(), "peer-1")
	if peer.AppliedSeq != 7 {
		t.Errorf("the peer applied %d transactions, want the 7 of its hello", peer.AppliedSeq)
	}
}

// TestTheRuntimeDoesNotCollectTheStreamOfTheOldAcknowledgements checks that
// the acknowledgements of the peers of a stream that was reset say nothing
// about the segments of the new stream.
//
// The source keeps the acknowledgement of a peer that went away. The number
// of the old stream may not be used to collect the segments of the new one.
func TestTheRuntimeDoesNotCollectTheStreamOfTheOldAcknowledgements(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	src, addr := startPeerAt(t, cfg)
	epoch := streamEpoch(src)
	stop, _ := startBaselinePeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	createTable(t, d)
	insert(t, d, "a")
	insert(t, d, "b")
	if !waitFor(t, func() bool { return src.Stats().PeerSeq > 0 }) {
		t.Fatalf("the peer did not acknowledge the stream: %+v", src.Stats().Peers)
	}
	// The peer goes away: the source keeps its acknowledgement.
	stop()
	time.Sleep(100 * time.Millisecond)

	// The stream of the spool is reset.
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}
	if !waitFor(t, func() bool {
		acks, err := src.sp.PeerAcks()
		return err == nil && len(acks) == 0
	}) {
		acks, _ := src.sp.PeerAcks()
		t.Fatalf("the spool holds the acknowledgements %+v of the old stream", acks)
	}
	if got := src.Stats().PeerSeq; got != 0 {
		t.Errorf("the threshold is %d after the reset, want 0", got)
	}
}
