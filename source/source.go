// Package source is the primary end of a relay.
//
// The source owns the primary database and the spool of its increments. It
// captures the committed transactions of the write-ahead log, it writes them
// into the spool and it pushes the segments of the spool to the peers.
//
// The two acknowledgements of a relay are separate. The capture
// acknowledgement says that the increments are in the local spool: it does
// not wait for the network and it lets the driver write the frames of the
// log back into the database. The peer acknowledgement says that the peers
// applied the increments: it lets the source collect the segments that the
// peers do not need any more.
//
// The source never blocks the business. A business transaction does not
// wait for the network, for the capture acknowledgement or for the peer
// acknowledgement. When the spool is full the capture stands still and the
// increments are captured again as soon as the spool has room again.
//
// A transaction that is bigger than the whole spool is the exception: it
// never fits into the spool. The source gives the chain of the segments up,
// the log is written back into the primary database and the peers get a new
// baseline.
package source

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/snapshot"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// Defaults of the configuration.
const (
	defaultScanInterval = time.Second
	defaultGCInterval   = 5 * time.Second
)

// closeTimeout bounds the time the runtime spends on the chain of the
// segments when it closes.
const closeTimeout = 30 * time.Second

// Config configures the primary end of a relay.
type Config struct {
	// Driver is the driver of the primary database. The application opens it
	// and hands it over, the runtime does not close it.
	Driver *driver.Driver
	// Spool holds the settings of the local spool. The runtime opens the
	// spool itself: the name of the database of the spool is taken from the
	// protocol configuration.
	Spool spool.Config
	// Protocol holds the settings of the connection to the peers: the
	// token file, the name of the database, the number of the stream and
	// the peers that may connect.
	Protocol protocol.Config
	// SnapshotDir is the directory the snapshots are written into.
	SnapshotDir string
	// ScanInterval is the interval of the periodic scan. The default is one
	// second.
	ScanInterval time.Duration
	// GCInterval is the interval of the poll of the acknowledgements of the
	// peers. The default is five seconds.
	GCInterval time.Duration
}

// withDefaults returns the configuration with the defaults filled in.
func (c Config) withDefaults() Config {
	if c.ScanInterval <= 0 {
		c.ScanInterval = defaultScanInterval
	}
	if c.GCInterval <= 0 {
		c.GCInterval = defaultGCInterval
	}
	return c
}

// PeerStat is the state of one peer.
type PeerStat struct {
	// ID is the name of the peer.
	ID string
	// Mode is the mode the peer joined in: incremental or full. A full peer
	// does not consume the increments of the chain: it takes a copy of the
	// primary database.
	Mode string
	// AppliedSeq is the highest sequence number the peer applied and
	// persisted.
	AppliedSeq uint64
	// LastAck is the time of the last acknowledgement of the peer.
	LastAck time.Time
	// Lag is the time since the last acknowledgement of the peer.
	Lag time.Duration
	// LagSeq is the number of the sequence numbers the peer did not apply.
	LagSeq uint64
	// Connected reports that the peer is on the line: it has a session
	// that ran the handshake.
	Connected bool
	// UnackedSegments is the number of the published segments the peer did
	// not apply: a segment the peer did not apply is one whose last
	// sequence number is above the sequence number the peer applied. It is
	// a lower bound for a peer that was released: the segments it missed
	// may have been collected already.
	UnackedSegments int
	// UnackedBytes is the number of bytes those segments hold.
	UnackedBytes int64
	// UnackedAge is the age of the oldest of them.
	UnackedAge time.Duration
	// Released reports that the peer does not hold the threshold of the
	// garbage collection back: the source let it go when the spool grew
	// too large.
	Released bool
}

// Stats is a snapshot of the state of the runtime.
type Stats struct {
	// Driver is the state of the driver of the primary database.
	Driver driver.Stats
	// Spool is the state of the spool.
	Spool spool.Stats
	// Pending is the work the spool holds: the increments that are not
	// published yet. The bytes of the segment that is open are reported in
	// OpenBytes.
	Pending spool.Pending
	// CapturedSeq is the highest sequence number that is durable in the
	// spool.
	CapturedSeq uint64
	// PeerSeq is the threshold of the garbage collection: the segments up
	// to this sequence number may be collected.
	PeerSeq uint64
	// LagSeq is the number of the sequence numbers above the threshold of
	// the collection.
	LagSeq uint64
	// Lag is the time since the last acknowledgement of the peer that is
	// the most behind among the peers that hold the threshold back.
	Lag time.Duration
	// LastAck is the time of the last acknowledgement of the peer that is
	// the most behind among the peers that hold the threshold back.
	LastAck time.Time
	// Peers holds the state of every peer the runtime knows.
	Peers []PeerStat
	// Connected reports that at least one peer is on the line.
	Connected bool
	// Sessions is the number of the sessions the source accepted since it
	// started.
	Sessions uint64
	// Resyncs is the number of the resyncs the source asked the peers
	// for since it started.
	Resyncs uint64
	// SpoolFull reports that the spool reached its limit and that the
	// capture stands still.
	SpoolFull bool
	// TxTooLargeBytes is the size of the transaction that did not fit into
	// the spool. The chain of the segments was given up because of it.
	//
	// The limit of the spool is in Spool.MaxBytes: the transaction is
	// bigger than the spool itself.
	TxTooLargeBytes int64
	// Idle reports that the runtime never had a peer and that it captures
	// nothing. The primary database is on its own: the runtime waits for a
	// peer instead of holding the write-ahead log of the primary database.
	Idle bool
	// SnapshotRequired reports that the chain is broken and that the peers
	// need a new baseline.
	SnapshotRequired bool
	// SnapshotReason explains why the chain is broken.
	SnapshotReason string
	// Abandons is the number of the chains the runtime gave up.
	Abandons uint64
	// LastError is the description of the last failure.
	LastError string
}

// Peer is the primary end of a relay.
//
// The peer captures the increments of the primary database, it writes them
// into the spool, it serves the segments of the spool to the peers and it
// collects the segments the peers acknowledged.
type Peer struct {
	cfg   Config
	drv   *driver.Driver
	sp    *spool.Spool
	prod  *snapshot.Producer
	proto *protocol.Source

	// gateMu guards the state of the capture gate.
	gateMu sync.Mutex
	// suspends is the number of the callers that suspended the capture.
	suspends int
	// resumed is closed when the capture continues. It is nil while the
	// capture runs.
	resumed chan struct{}
	// roundEnd is closed when the capture round that is running ends. It is
	// nil while no round is running.
	roundEnd chan struct{}

	// activateMu serializes the activation of the capture. Two peers may
	// connect at the same time: only the first one activates the runtime.
	activateMu sync.Mutex

	// abandonMu serializes the abandon of the chain. The capture and the
	// collection may give the chain up at the same time: the chain is given
	// up once.
	abandonMu sync.Mutex

	// mu guards the state below.
	mu sync.Mutex
	// pending holds the transactions that did not fit into the spool.
	pending []spool.Tx
	// spoolFull reports that the spool reached its limit.
	spoolFull bool
	// txTooLargeBytes is the size of the transaction that did not fit into
	// the spool.
	txTooLargeBytes int64
	// snapshotRequired reports that the chain is broken.
	snapshotRequired bool
	// snapshotReason explains why the chain is broken.
	snapshotReason string
	// abandons is the number of the chains the runtime gave up.
	abandons uint64
	// lastErr is the error of the last failure.
	lastErr error
	// ackSeq holds the sequence number that was written into the
	// acknowledgement of every peer of the spool.
	ackSeq map[string]uint64
	// released holds the peers that do not hold the threshold of the
	// garbage collection back.
	released map[string]releasedPeer
	// threshold is the sequence number every peer that is not released
	// acknowledged.
	threshold uint64
	// appliedSeen is the sequence number the protocol reported the last
	// time it was read.
	appliedSeen uint64
	// resumePos is the position the runtime continues from after a restart.
	resumePos spool.Pos
	// resumeSeq is the sequence number the runtime continues from.
	resumeSeq uint64
	// resumeSet reports that resumePos belongs to a chain.
	resumeSet bool
	// continuityChecked reports that the continuity of the chain was
	// decided.
	continuityChecked bool
	// idle reports that the runtime never had a peer and that it captures
	// nothing.
	idle bool

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once

	// runMu guards the start of the run against the close of the runtime.
	runMu sync.Mutex
	// closed reports that the runtime was closed.
	closed bool
}

// Open opens the runtime of the primary end of a relay.
//
// The spool is opened and the producer of the snapshots and the server of
// the protocol are built. The driver is not closed by the runtime: the
// application closes it.
func Open(ctx context.Context, cfg Config) (*Peer, error) {
	cfg = cfg.withDefaults()
	if cfg.Driver == nil {
		return nil, errors.New("source: the driver is empty")
	}
	if cfg.Spool.Root == "" {
		return nil, errors.New("source: the root directory of the spool is empty")
	}
	if cfg.Protocol.DatabaseID == "" {
		return nil, errors.New("source: the database ID is empty")
	}
	if cfg.SnapshotDir == "" {
		return nil, errors.New("source: the directory of the snapshots is empty")
	}

	// The segments of the spool belong to the database of the protocol.
	cfg.Spool.DatabaseID = cfg.Protocol.DatabaseID

	sp, err := spool.Open(ctx, cfg.Spool)
	broken := ""
	if err != nil {
		if !errors.Is(err, spool.ErrChainBroken) || sp == nil {
			return nil, err
		}
		// The chain of the segments has a hole. It is of no use any more:
		// the spool starts a new chain and the peers need a new
		// baseline.
		broken = err.Error()
		if err := sp.Reset(ctx); err != nil {
			_ = sp.Close()
			return nil, err
		}
		// The marker describes the chain that is gone.
		if err := removeMarker(markerPathOf(cfg)); err != nil {
			_ = sp.Close()
			return nil, err
		}
	}

	p := &Peer{
		cfg:      cfg,
		drv:      cfg.Driver,
		sp:       sp,
		ackSeq:   map[string]uint64{},
		released: map[string]releasedPeer{},
	}
	prod, err := snapshot.New(snapshot.Config{
		Dir:        cfg.SnapshotDir,
		DatabaseID: cfg.Protocol.DatabaseID,
		StreamID:   cfg.Protocol.StreamID,
	}, cfg.Driver, sp, p)
	if err != nil {
		_ = sp.Close()
		return nil, err
	}
	p.prod = prod

	// The runtime tells the protocol when a peer connects: the capture
	// starts when the first peer asks for a baseline. The callback of the
	// caller runs first.
	if outer := cfg.Protocol.OnPeerConnected; outer != nil {
		cfg.Protocol.OnPeerConnected = func(ctx context.Context, peerID string, mode protocol.Mode) error {
			if err := outer(ctx, peerID, mode); err != nil {
				return err
			}
			return p.onPeerConnected(ctx, peerID, mode)
		}
	} else {
		cfg.Protocol.OnPeerConnected = p.onPeerConnected
	}
	src, err := protocol.NewSourceWithSnapshot(cfg.Protocol, protocol.NewSpoolSource(sp), &snapshotProvider{inner: prod, p: p})
	if err != nil {
		_ = sp.Close()
		return nil, err
	}
	p.proto = src

	// The runtime continues from the durable acknowledgement of the spool:
	// the increments it holds are captured again.
	ack, err := sp.Durable()
	if err != nil {
		_ = sp.Close()
		return nil, err
	}
	if ack.Seq > 0 {
		p.resumePos = ack.Pos
		p.resumeSeq = ack.Seq
		p.resumeSet = true
	}
	if broken != "" {
		p.snapshotRequired = true
		p.snapshotReason = broken
	}
	// The threshold of the garbage collection starts at the sequence number
	// the peers acknowledged before the runtime started.
	acks, err := p.sp.PeerAcks()
	if err != nil {
		_ = sp.Close()
		return nil, err
	}
	p.threshold = p.gcThreshold(acks)

	// The runtime is idle when no peer ever connected and when nothing was
	// captured yet. The acknowledgements of the peers and the durable
	// acknowledgement of the spool are on the disk: a restart does not
	// forget that the runtime had a peer.
	p.idle = len(acks) == 0 && ack.Seq == 0
	if p.idle {
		// The driver gives the space of the write-ahead log back on its
		// own: nobody acknowledges the capture while the runtime is idle.
		p.drv.SetIdle(true)
	}

	p.ctx, p.cancel = context.WithCancel(ctx)
	return p, nil
}

// Run serves the peers and captures the increments of the primary database.
//
// The run ends when the context is done or when the listener fails. The
// server closes the listener when the context is done, the caller may close
// it to stop the relay.
func (p *Peer) Run(ctx context.Context, ln net.Listener) error {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()

	// The loops are started under the lock of the run, so that a close
	// that waits for them does not wait for a start that did not happen
	// yet.
	p.runMu.Lock()
	if p.closed {
		p.runMu.Unlock()
		return errors.New("source: the runtime is closed")
	}
	p.wg.Add(2)
	p.runMu.Unlock()

	go func() {
		defer p.wg.Done()
		p.captureLoop(rctx)
	}()
	go func() {
		defer p.wg.Done()
		p.gcLoop(rctx)
	}()

	err := p.proto.Serve(rctx, ln)
	cancel()
	p.wg.Wait()
	return err
}

// Stats returns a snapshot of the state of the runtime.
func (p *Peer) Stats() Stats {
	p.mu.Lock()
	st := Stats{
		PeerSeq:          p.threshold,
		SpoolFull:        p.spoolFull,
		TxTooLargeBytes:  p.txTooLargeBytes,
		SnapshotRequired: p.snapshotRequired,
		SnapshotReason:   p.snapshotReason,
		Idle:             p.idle,
		Abandons:         p.abandons,
	}
	if p.lastErr != nil {
		st.LastError = p.lastErr.Error()
	}
	p.mu.Unlock()

	st.Driver = p.drv.Stats()
	st.Spool = p.sp.Stats()
	// The chain of the spool is not broken: the runtime repairs a broken
	// chain when it opens the spool.
	if pending, err := p.sp.Pending(); err == nil {
		st.Pending = pending
	}
	st.Sessions = p.proto.Sessions()
	st.Resyncs = p.proto.Resyncs()
	st.CapturedSeq = st.Spool.DurableSeq
	st.Peers = p.peerStats()
	for i := range st.Peers {
		if st.CapturedSeq > st.Peers[i].AppliedSeq {
			st.Peers[i].LagSeq = st.CapturedSeq - st.Peers[i].AppliedSeq
		}
		if !st.Peers[i].LastAck.IsZero() {
			st.Peers[i].Lag = time.Since(st.Peers[i].LastAck)
		}
	}
	// The runtime is connected when a peer is on the line: the flag and the
	// peers come from the same snapshot.
	for _, peer := range st.Peers {
		if peer.Connected {
			st.Connected = true
			break
		}
	}
	// The peers that were released do not hold the chain back: the lag of
	// the runtime is the lag of the peers that count.
	for _, peer := range st.Peers {
		if peer.Released || peer.LastAck.IsZero() {
			continue
		}
		if st.LastAck.IsZero() || peer.LastAck.Before(st.LastAck) {
			st.LastAck = peer.LastAck
		}
	}
	if st.CapturedSeq > st.PeerSeq {
		st.LagSeq = st.CapturedSeq - st.PeerSeq
	}
	if !st.LastAck.IsZero() {
		st.Lag = time.Since(st.LastAck)
	}
	return st
}

// peerStats returns the state of every peer the runtime knows.
//
// The peers of the protocol are the ones that showed up while the runtime
// runs, the peers of the spool are the ones that consumed the chain before
// the runtime started.
func (p *Peer) peerStats() []PeerStat {
	epoch := p.sp.Epoch()
	states := map[string]*PeerStat{}
	if acks, err := p.sp.PeerAcks(); err == nil {
		for _, a := range acks {
			states[a.ID] = &PeerStat{
				ID:         a.ID,
				Mode:       protocol.ModeIncremental.String(),
				AppliedSeq: effectiveSeq(a.Epoch, a.Seq, epoch),
				LastAck:    a.UpdatedAt,
			}
		}
	}
	for _, a := range p.proto.PeerAcks() {
		st, ok := states[a.ID]
		if !ok {
			st = &PeerStat{ID: a.ID, Mode: protocol.ModeIncremental.String()}
			states[a.ID] = st
		}
		st.Mode = a.Mode.String()
		st.AppliedSeq = effectiveSeq(a.Epoch, a.Seq, epoch)
		st.LastAck = a.UpdatedAt
	}
	// The handshake of a peer and the acknowledgement of the peer are two
	// steps: a peer that is on the line is in the list before its
	// acknowledgement is recorded.
	for _, id := range p.proto.ConnectedPeers() {
		st, ok := states[id]
		if !ok {
			st = &PeerStat{ID: id, Mode: protocol.ModeIncremental.String()}
			states[id] = st
		}
		st.Connected = true
	}
	// The chain of the spool is not broken: the runtime repairs a broken
	// chain when it opens the spool.
	if segs, err := p.sp.Segments(); err == nil {
		for _, st := range states {
			st.UnackedSegments, st.UnackedBytes, st.UnackedAge = unackedFor(segs, st.AppliedSeq)
		}
	}
	out := make([]PeerStat, 0, len(states))
	for _, st := range states {
		if p.isReleased(st.ID) {
			st.Released = true
		}
		out = append(out, *st)
	}
	slices.SortFunc(out, func(a, b PeerStat) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// unackedFor returns the published segments the peer with the given sequence
// number did not apply: their number, their bytes and the age of the oldest
// of them.
func unackedFor(segs []spool.SegmentRef, seq uint64) (segments int, bytes int64, age time.Duration) {
	oldest := time.Time{}
	for _, seg := range segs {
		if seg.SeqEnd <= seq {
			continue
		}
		segments++
		bytes += seg.Bytes
		if oldest.IsZero() || seg.CreatedAt.Before(oldest) {
			oldest = seg.CreatedAt
		}
	}
	if !oldest.IsZero() {
		age = time.Since(oldest)
	}
	return segments, bytes, age
}

// Close stops the runtime and releases the spool.
//
// The runtime writes the transactions that are still pending into the spool,
// it captures the transactions that were committed after the last round, it
// publishes the segments and it marks the chain of the segments as complete.
// The marker tells the next runtime that the chain covers the primary
// database.
//
// The application has to stop writing to the primary database before it
// closes the runtime: a transaction that is committed afterwards is not in
// the chain.
//
// Close does not report a failure: the state of the chain is reported in the
// statistics of the runtime.
//
// The driver is not closed: the application owns it.
func (p *Peer) Close() error {
	p.closeOnce.Do(func() {
		p.runMu.Lock()
		p.closed = true
		p.cancel()
		p.wg.Wait()
		p.runMu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if err := p.finishChain(ctx); err != nil {
			p.setError(err)
		}
		_ = p.sp.Close()
	})
	return nil
}

// finishChain writes the transactions that are still pending into the spool
// and marks the chain of the segments as complete.
//
// The marker says that the chain covers the primary database. It is only
// written when the chain ends where the capture cursor of the driver ends: a
// chain that ends somewhere else may have a hole.
func (p *Peer) finishChain(ctx context.Context) error {
	if err := p.writePending(ctx); err != nil {
		return err
	}
	// The capture stands still: the transactions that were committed after
	// the last round are not in the chain yet. A runtime that is idle
	// captured nothing: there is nothing to capture.
	if !p.isIdle() {
		if err := p.captureTheRest(ctx); err != nil {
			return err
		}
	}
	if err := p.sp.Flush(ctx); err != nil {
		return err
	}
	pending, err := p.sp.Pending()
	if err != nil {
		return err
	}
	if pending.Due {
		if err := p.sp.Sync(ctx); err != nil {
			return err
		}
	}
	ack, err := p.sp.Durable()
	if err != nil {
		return err
	}
	if ack.Seq == 0 {
		// The chain is empty: there is nothing to mark and nothing that
		// could have a hole.
		return removeMarker(p.markerPath())
	}
	cursor := p.drv.Stats().CaptureCursor
	switch {
	case p.hasPending():
		return p.discardMarker("the transactions that did not fit into the spool are not in the chain")
	case samePosition(ack.Pos, cursor):
		// The chain ends where the driver captured up to: it covers the
		// primary database.
		return writeMarker(p.markerPath(), cleanMarker{Seq: ack.Seq, Pos: markerPosOf(ack.Pos)})
	case p.chainUnchanged(ack):
		// The driver captured nothing and the chain did not move since the
		// runtime started: the marker of the last clean close describes
		// the chain and it stays.
		return nil
	default:
		return p.discardMarker("the chain does not end where the driver captured up to")
	}
}

// discardMarker removes the marker of the last clean close and reports that
// the chain does not cover the primary database.
func (p *Peer) discardMarker(reason string) error {
	if err := removeMarker(p.markerPath()); err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", errChainIncomplete, reason)
}

// chainUnchanged reports whether the chain of the segments is the chain the
// runtime continued from.
//
// The marker of the last clean close describes that chain: it stays accurate
// as long as the chain does not move.
func (p *Peer) chainUnchanged(ack spool.Ack) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.resumeSet {
		return false
	}
	return ack.Seq == p.resumeSeq && samePosition(ack.Pos, toDriverPos(p.resumePos))
}

// Suspend stops the capture and waits for the round that is running to end.
//
// The returned function starts the capture again. The producer of the
// snapshots suspends the capture while it takes a snapshot: the snapshot and
// the drain that follows it have to see the same transactions.
//
// The capture stands still until every caller that suspended it called the
// returned function.
func (p *Peer) Suspend(ctx context.Context) (func(), error) {
	p.gateMu.Lock()
	p.suspends++
	ch := p.resumed
	if ch == nil {
		ch = make(chan struct{})
		p.resumed = ch
	}
	end := p.roundEnd
	p.gateMu.Unlock()

	// The round that is running has to end before the capture stands still.
	if end != nil {
		select {
		case <-end:
		case <-ctx.Done():
			p.resumeCapture(ch)
			return nil, ctx.Err()
		}
	}
	return func() { p.resumeCapture(ch) }, nil
}

// resumeCapture starts the capture again.
//
// The capture continues when every caller that suspended it resumed.
func (p *Peer) resumeCapture(ch chan struct{}) {
	p.gateMu.Lock()
	defer p.gateMu.Unlock()
	if p.resumed != ch {
		return
	}
	p.suspends--
	if p.suspends > 0 {
		return
	}
	close(ch)
	p.resumed = nil
}

// onPeerConnected starts the capture when the first peer connects.
//
// The runtime is idle until a peer proves itself. The peer asks for a
// baseline right away, so the capture has to run before the snapshot is
// taken: the chain of the segments starts at the baseline of the peer.
//
// A full peer does not consume the increments of the chain: it takes a copy
// of the primary database and it comes back for the next one. The runtime
// stays idle for it: nobody consumes the chain and the driver may write the
// frames of the log back into the database.
//
// The order is fixed:
//
//  1. The capture is suspended and the round that is running ends. A round
//     that is half way through the switch may not write into the spool.
//  2. The driver is told that the consumer acknowledges the capture again.
//  3. The chain of the segments starts over: the epoch is raised and the
//     segments of the old chain are gone.
//  4. The chain starts with the transactions that the log holds now.
//  5. The capture continues.
//
// The epoch is raised before the handshake is answered, so that the peer
// that connects gets the epoch of the new chain and does not need a resync
// of its own.
func (p *Peer) onPeerConnected(ctx context.Context, peerID string, mode protocol.Mode) error {
	if mode == protocol.ModeFull {
		// The peer does not consume the chain: the runtime stays idle and
		// the driver gives the space of the log back to SQLite.
		return nil
	}
	p.activateMu.Lock()
	defer p.activateMu.Unlock()

	if !p.isIdle() {
		// The capture runs already: the peer joins the chain that is there.
		return nil
	}

	// The capture stands still: a round that is running may not be half
	// way through the switch.
	resume, err := p.Suspend(ctx)
	if err != nil {
		return err
	}
	defer resume()

	p.drv.SetIdle(false)
	if err := p.sp.Reset(ctx); err != nil {
		return err
	}
	// The marker describes a chain that is gone.
	if err := removeMarker(p.markerPath()); err != nil {
		return err
	}

	p.mu.Lock()
	p.idle = false
	p.threshold = 0
	p.ackSeq = map[string]uint64{}
	p.released = map[string]releasedPeer{}
	// The position the runtime continued from belongs to the chain that is
	// gone.
	p.resumeSet = false
	p.continuityChecked = false
	p.mu.Unlock()

	// The chain starts with the transactions that the log holds now. The
	// capture of the round below is not left to the loop: the log of the
	// driver does not write the frames back any more, so the generation of
	// the log stays the one the chain starts in.
	if err := p.round(ctx); err != nil {
		// The activation failed: the runtime waits for a peer again.
		p.drv.SetIdle(true)
		p.mu.Lock()
		p.idle = true
		p.mu.Unlock()
		return err
	}
	return nil
}

// isIdle reports whether the runtime captures nothing.
func (p *Peer) isIdle() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idle
}

// setError remembers the error of the last failure.
func (p *Peer) setError(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastErr = err
}

// toDriverPos turns the position of the spool into the position of the
// driver.
func toDriverPos(pos spool.Pos) driver.Position {
	return driver.Position{
		Salt1:     pos.Salt1,
		Salt2:     pos.Salt2,
		Frame:     pos.Frame,
		WALOffset: pos.WALOffset,
	}
}

// samePosition reports whether a position of the spool and a position of the
// driver name the same frame of the same generation.
func samePosition(pos spool.Pos, cursor driver.Position) bool {
	return pos.Salt1 == cursor.Salt1 &&
		pos.Salt2 == cursor.Salt2 &&
		pos.Frame == cursor.Frame
}
