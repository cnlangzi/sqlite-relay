// Package source is the primary end of a relay.
//
// A committed transaction is never lost: it is either in the spool or it is
// already checkpointed into the primary database. The space of the write-ahead
// log is reused only after the spool has taken the increments.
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
// never fits into the spool. The source gives the stream of the segments up,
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
	"github.com/cnlangzi/sqlite-relay/internal/failure"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/snapshot"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// The kinds of the failures of the runtime.
//
// A failure belongs to the operation it happened in: the failure is over when
// an operation of the same kind worked once.
type sourceKind int

const (
	// sourceCapture is the kind of the failures of the capture of the
	// increments of the primary database.
	sourceCapture sourceKind = iota
	// sourceSpool is the kind of the failures of the writes into the spool.
	sourceSpool
	// sourceCollect is the kind of the failures of the collection of the
	// segments.
	sourceCollect
	// sourceSnapshot is the kind of the failures of the snapshots.
	sourceSnapshot
	// sourceProtect is the kind of the failures of the protection of the
	// primary database.
	sourceProtect
	// sourcePeer is the kind of the failures of the peers.
	sourcePeer
	// sourceDisabled is the kind of the failures of the file that holds the
	// disabled peers.
	sourceDisabled
	// sourceClose is the kind of the failures of the close of the runtime.
	sourceClose
)

// Defaults of the configuration.
const (
	defaultScanInterval = time.Second
	defaultGCInterval   = 5 * time.Second
)

// closeTimeout bounds the time the runtime spends on the stream of the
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
	// does not consume the increments of the stream: it takes a copy of the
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
	// Disabled reports that the operator disabled the peer.
	Disabled bool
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
	// Isolated reports that the runtime isolated the peer: it does not hold
	// the threshold of the collection back and it has to wait for its
	// cooldown before it may connect again.
	Isolated bool
	// CooldownUntil is the time the peer may connect again.
	CooldownUntil time.Time
	// CooldownStreak is the number of times the peer was isolated in a row.
	CooldownStreak int
	// LastProgressSeq is the sequence number the peer applied the last time
	// it made progress.
	LastProgressSeq uint64
	// LastProgressAt is the time the peer made progress the last time.
	LastProgressAt time.Time
	// SnapshotBytes is the number of bytes of the snapshot that are on the
	// disk of the peer.
	SnapshotBytes uint64
	// SnapshotTotal is the size of the file of the snapshot.
	SnapshotTotal uint64
	// SnapshotLanes is the number of the lanes of the snapshot download.
	SnapshotLanes int
	// SnapshotRate is the rate of the snapshot download in bytes per second.
	SnapshotRate float64
	// SnapshotETA is the estimated time the snapshot download needs.
	SnapshotETA time.Duration
	// IncrementRate is the number of bytes per second the peer applied over
	// the sliding window.
	IncrementRate float64
	// IncrementETA is the time the peer needs to apply the published
	// segments it did not apply yet, at the rate of the window.
	IncrementETA time.Duration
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
	// DisabledPeers holds the names of the peers the operator disabled.
	DisabledPeers []string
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
	// the spool. The stream of the segments was given up because of it.
	//
	// The limit of the spool is in Spool.MaxBytes: the transaction is
	// bigger than the spool itself.
	TxTooLargeBytes int64
	// Capturing reports that the runtime captures the increments of the
	// primary database. The capture is closed while the stream of the
	// segments has no baseline: the primary database is on its own and the
	// driver writes the frames of the log back into the database file.
	Capturing bool
	// Paused reports that the runtime refuses the peers that connect: the
	// relay to the peers is paused by the operator.
	//
	// A successful pause captures nothing and the primary database works as
	// if it had no peer. A pause that could not break the stream holds: the
	// peers stay refused and the runtime reports the failure.
	Paused bool
	// Protected reports that the runtime protects the primary database: the
	// relay cannot keep up and the runtime stopped it. The admission is
	// closed, the capture is closed and the peers have to take a new
	// baseline.
	//
	// The protection is not the pause of the operator: the runtime lifts it
	// on its own when the primary database is out of the danger.
	Protected bool
	// ProtectionReason explains why the protection holds.
	ProtectionReason string
	// ProtectionSince is the time the protection began.
	ProtectionSince time.Time
	// ProtectionCount is the number of protections the runtime entered.
	ProtectionCount uint64
	// NextProbeAt is the time the next probe of the recovery may run.
	NextProbeAt time.Time
	// RecoveredAt is the time the last protection was lifted.
	RecoveredAt time.Time
	// SnapshotRequired reports that the stream is broken and that the peers
	// need a new baseline.
	SnapshotRequired bool
	// SnapshotReason explains why the stream is broken.
	SnapshotReason string
	// Abandons is the number of the streams the runtime gave up.
	Abandons uint64
	// LastError is the description of the failure that is not over yet. It is
	// empty while the runtime has no such failure.
	LastError string
	// LastErrorAt is the time of the last failure. It stays when the failure
	// is over.
	LastErrorAt time.Time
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
	// spoolSrc gives the segments of the spool to the protocol. It knows the
	// lowest sequence number the spool can still provide.
	spoolSrc *protocol.SpoolSource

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

	// abandonMu serializes the operations that break the stream of the
	// segments. The capture and the collection may give the stream up at the
	// same time: the stream is given up once. The pause of the peers breaks
	// the stream as well.
	abandonMu sync.Mutex

	// collectMu serializes the collection of the segments: the loop of the
	// collection and the watchdog of the primary database collect at the
	// same time.
	collectMu sync.Mutex

	// isolateMu guards the state of the isolation.
	isolateMu sync.Mutex
	// isolating reports that the isolation of the peers is running.
	isolating bool

	// pendingMu serializes the writes of the transactions that did not fit
	// into the spool. The capture, the collection and the watchdog of the
	// primary database write them: a transaction that is written twice ends
	// up in the stream twice.
	pendingMu sync.Mutex

	// protectMu guards the state of the protection of the primary database.
	protectMu sync.Mutex
	// protection is the state of the protection.
	protection protectionState

	// pauseMu guards the state of the pause.
	pauseMu sync.Mutex
	// paused reports that the runtime refuses the peers: they are refused at
	// the handshake and no baseline is produced for them.
	paused bool
	// pauseOpMu serializes the pause and the resume of the peers: the two
	// operations of the operator do not interleave.
	pauseOpMu sync.Mutex

	// mu guards the state below.
	mu sync.Mutex
	// pending holds the transactions that did not fit into the spool.
	pending []spool.Tx
	// spoolFull reports that the spool reached its limit.
	spoolFull bool
	// txTooLargeBytes is the size of the transaction that did not fit into
	// the spool.
	txTooLargeBytes int64
	// snapshotRequired reports that the stream is broken.
	snapshotRequired bool
	// snapshotReason explains why the stream is broken.
	snapshotReason string
	// abandons is the number of the streams the runtime gave up.
	abandons uint64
	// failures holds the failures of the runtime that are not over yet.
	failures failure.Tracker[sourceKind]
	// ackSeq holds the sequence number that was written into the
	// acknowledgement of every peer of the spool.
	ackSeq map[string]uint64
	// released holds the peers that do not hold the threshold of the
	// garbage collection back.
	released map[string]releasedPeer
	// states holds the state of every peer the runtime watches.
	states map[string]*peerState
	// disabled holds the peers the operator disabled.
	disabled map[string]struct{}
	// increments holds the sliding window of the progress of the peers.
	increments map[string]*incrementWindow
	// collectedEpoch is the stream of the collected segments. collectedBytes
	// and collectedSeqEnd hold the bytes and the last sequence number of the
	// segments the collection removed: the rate of the peers counts the
	// bytes they applied after the segments are gone.
	collectedEpoch  uint64
	collectedBytes  int64
	collectedSeqEnd uint64
	// wake tells the watchdog that the spool is full. The check of the
	// pressure of the primary database does not wait for the next tick when
	// the spool refuses a transaction.
	wake chan struct{}
	// lastBacklog is the backlog of the round of the capture of the last
	// check of the watchdog.
	lastBacklog int64
	// backlog is the number of bytes the log held that the capture did not
	// acknowledge. The capture samples it in every round: the watchdog reads
	// it and it does not wait for the lock of the spool.
	backlog int64
	// stalled is the number of checks the capture stood still.
	stalled int
	// resetEpoch is the epoch the stream of the segments is raised to when it
	// is given up. The epoch is fixed when the stream is given up: a retry of
	// the reset does not raise the epoch a second time.
	resetEpoch uint64
	// threshold is the sequence number every peer that is not released
	// acknowledged.
	threshold uint64
	// resumePos is the position the runtime continues from after a restart.
	resumePos spool.Pos
	// resumeSeq is the sequence number the runtime continues from.
	resumeSeq uint64
	// resumeSet reports that resumePos belongs to a stream.
	resumeSet bool
	// continuityChecked reports that the continuity of the stream was
	// decided.
	continuityChecked bool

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
	reset := false
	if err != nil {
		if !errors.Is(err, spool.ErrStreamBroken) || sp == nil {
			return nil, err
		}
		// The stream of the segments has a hole. It is of no use any more:
		// the spool starts a new stream and the peers need a new
		// baseline.
		broken = err.Error()
		if err := sp.Reset(ctx, sp.Epoch()+1); err != nil {
			_ = sp.Close()
			return nil, err
		}
		// The marker describes the stream that is gone.
		if err := removeMarker(markerPathOf(cfg)); err != nil {
			_ = sp.Close()
			return nil, err
		}
		reset = true
	}

	// The spool and the write-ahead log of the primary database live on
	// different disks and they hold different increments: the limit of the
	// spool has to be the bigger one. The limit of the log is the brake of the
	// driver: it gives the space of the log back when no consumer holds the
	// frames of the log. The limit of the spool is the budget of the runtime:
	// the log may not hold more bytes outside of the spool than the spool may
	// hold.
	spoolMax, walMax := sp.Stats().MaxBytes, cfg.Driver.WALMaxBytes()
	if spoolMax <= walMax {
		_ = sp.Close()
		return nil, fmt.Errorf("source: the spool may hold %d bytes, the write-ahead log of the primary may hold %d bytes: "+
			"the limit of the spool must be greater than the limit of the write-ahead log", spoolMax, walMax)
	}

	p := &Peer{
		drv:        cfg.Driver,
		sp:         sp,
		ackSeq:     map[string]uint64{},
		released:   map[string]releasedPeer{},
		states:     map[string]*peerState{},
		disabled:   map[string]struct{}{},
		increments: map[string]*incrementWindow{},
		wake:       make(chan struct{}, 1),
	}
	// The runtime refuses the peers while it is paused and while it protects
	// the primary database: the reason of the refusal is part of the answer
	// of the handshake.
	cfg.Protocol.OnPeerConnected = p.refuseWhenClosed(cfg.Protocol.OnPeerConnected)
	p.cfg = cfg
	// The disabled peers are read before the threshold of the collection is
	// computed: a disabled peer may not hold the segments back.
	disabled, derr := readDisabledPeers(disabledPeersPathOf(cfg))
	if derr != nil {
		// The file is of no use: every peer is served and the failure stays
		// visible in the statistics until the file is written again.
		p.fail(sourceDisabled, derr)
	} else {
		p.disabled = disabled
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

	spoolSrc := protocol.NewSpoolSource(sp)
	src, err := protocol.NewSourceWithSnapshot(cfg.Protocol, spoolSrc, &snapshotProvider{p: p})
	if err != nil {
		_ = sp.Close()
		return nil, err
	}
	p.proto = src
	p.spoolSrc = spoolSrc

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
	p.threshold = p.gcThreshold(sp.Epoch(), acks)

	// The stream of the segments is alive when it holds the increments that
	// were captured or when the peers of the stream are known. A stream that
	// is not alive is of no use to anybody: it is reset once, the epoch is
	// raised and the peers that hold an old baseline get a resync.
	if !reset && ack.Seq == 0 && len(acks) == 0 {
		if err := sp.Reset(ctx, sp.Epoch()+1); err != nil {
			_ = sp.Close()
			return nil, err
		}
		// The marker describes the stream that is gone.
		if err := removeMarker(p.markerPath()); err != nil {
			_ = sp.Close()
			return nil, err
		}
		reset = true
	}
	if reset {
		// The stream has no baseline: the capture is closed until a peer
		// asks for one. The driver gives the space of the write-ahead log
		// back on its own.
		p.drv.StopCapture()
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
	p.wg.Add(3)
	p.runMu.Unlock()

	go func() {
		defer p.wg.Done()
		p.captureLoop(rctx)
	}()
	go func() {
		defer p.wg.Done()
		p.gcLoop(rctx)
	}()
	go func() {
		defer p.wg.Done()
		p.watchdogLoop(rctx)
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
		Capturing:        p.drv.Capturing(),
		Abandons:         p.abandons,
		DisabledPeers:    p.disabledListLocked(),
	}
	p.mu.Unlock()

	// The failure that is not over yet is the one the operator has to look
	// at: the failures of the other operations are over.
	if entry, ok := p.failures.Current(); ok {
		st.LastError = entry.Err.Error()
	}
	st.LastErrorAt = p.failures.LastAt()

	// The state of the pause is read outside of the lock of the runtime: the
	// lock of the pause comes before the lock of the runtime.
	st.Paused = p.isPaused()
	// The state of the protection is read outside of the lock of the runtime
	// as well.
	p.protectMu.Lock()
	st.Protected = p.protection.active
	st.ProtectionReason = p.protection.reason
	st.ProtectionSince = p.protection.since
	st.ProtectionCount = p.protection.count
	st.NextProbeAt = p.protection.nextProbeAt
	st.RecoveredAt = p.protection.recoveredAt
	p.protectMu.Unlock()

	st.Driver = p.drv.Stats()
	st.Spool = p.sp.Stats()
	// The stream of the spool is not broken: the runtime repairs a broken
	// stream when it opens the spool.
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
		if peer.Connected && !peer.Disabled {
			st.Connected = true
			break
		}
	}
	// The peers that were released or disabled do not hold the stream back:
	// the lag of the runtime is the lag of the peers that count.
	for _, peer := range st.Peers {
		if peer.Disabled || peer.Released || peer.LastAck.IsZero() {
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
// runs, the peers of the spool are the ones that consumed the stream before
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
			st = &PeerStat{ID: a.ID}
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
	// The stream of the spool is not broken: the runtime repairs a broken
	// stream when it opens the spool.
	if segs, err := p.sp.Segments(); err == nil {
		for _, st := range states {
			st.UnackedSegments, st.UnackedBytes, st.UnackedAge = unackedFor(segs, st.AppliedSeq)
		}
	}
	// A peer that disappeared from the statistics starts its window over.
	p.mu.Lock()
	for id := range p.increments {
		if _, ok := states[id]; !ok {
			delete(p.increments, id)
		}
	}
	p.mu.Unlock()
	out := make([]PeerStat, 0, len(states))
	for _, st := range states {
		if p.isDisabled(st.ID) {
			st.Disabled = true
		} else {
			if p.isReleased(st.ID) {
				st.Released = true
			}
			p.noteIsolation(st)
			p.noteIncrement(st, epoch)
		}
		progress := p.proto.SnapshotProgress(st.ID)
		st.SnapshotBytes = progress.Received
		st.SnapshotTotal = progress.Total
		st.SnapshotLanes = progress.Lanes
		st.SnapshotRate = progress.Rate
		st.SnapshotETA = progress.ETA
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
// publishes the segments and it marks the stream of the segments as complete.
// The marker tells the next runtime that the stream covers the primary
// database.
//
// The application has to stop writing to the primary database before it
// closes the runtime: a transaction that is committed afterwards is not in
// the stream.
//
// Close does not report a failure: the state of the stream is reported in the
// statistics of the runtime.
//
// The driver is not closed: the application owns it. The driver holds the
// frames of the log until the consumer acknowledges them: close the driver
// when the runtime is closed for good, the space of the log is given back
// then.
func (p *Peer) Close() error {
	p.closeOnce.Do(func() {
		p.runMu.Lock()
		p.closed = true
		p.cancel()
		p.wg.Wait()
		p.runMu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if err := p.finishStream(ctx); err != nil {
			p.fail(sourceClose, err)
		}
		// The file of the baseline is gone: the disk holds nothing of the
		// stream any more.
		p.prod.Release()
		_ = p.sp.Close()
	})
	return nil
}

// finishStream writes the transactions that are still pending into the spool
// and marks the stream of the segments as complete.
//
// The marker says that the stream covers the primary database. It is only
// written when the stream ends where the capture cursor of the driver ends: a
// stream that ends somewhere else may have a hole.
func (p *Peer) finishStream(ctx context.Context) error {
	if err := p.writePending(ctx); err != nil {
		return err
	}
	// The capture stands still: the transactions that were committed after
	// the last round are not in the stream yet. A runtime that does not
	// capture captured nothing: there is nothing to capture.
	if p.drv.Capturing() {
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
		// The stream is empty: there is nothing to mark and nothing that
		// could have a hole.
		return removeMarker(p.markerPath())
	}
	cursor := p.drv.Stats().CaptureCursor
	switch {
	case p.hasPending():
		return p.discardMarker("the transactions that did not fit into the spool are not in the stream")
	case samePosition(ack.Pos, cursor):
		// The stream ends where the driver captured up to: it covers the
		// primary database.
		return writeMarker(p.markerPath(), cleanMarker{Seq: ack.Seq, Pos: markerPosOf(ack.Pos)})
	case p.streamUnchanged(ack):
		// The driver captured nothing and the stream did not move since the
		// runtime started: the marker of the last clean close describes
		// the stream and it stays.
		return nil
	default:
		return p.discardMarker("the stream does not end where the driver captured up to")
	}
}

// discardMarker removes the marker of the last clean close and reports that
// the stream does not cover the primary database.
func (p *Peer) discardMarker(reason string) error {
	if err := removeMarker(p.markerPath()); err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", errStreamIncomplete, reason)
}

// streamUnchanged reports whether the stream of the segments is the stream the
// runtime continued from.
//
// The marker of the last clean close describes that stream: it stays accurate
// as long as the stream does not move.
func (p *Peer) streamUnchanged(ack spool.Ack) bool {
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

// clearSnapshotRequired forgets that the peers need a new baseline.
//
// The baseline is the anchor of the stream: the peer that took it does not
// need another one. The part of the stream that it did not apply yet is
// reported as the lag of the peer.
func (p *Peer) clearSnapshotRequired() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snapshotRequired = false
	p.snapshotReason = ""
}

// fail remembers a failure of the runtime.
//
// The kind names the operation the failure belongs to: the failure is over
// when an operation of that kind worked.
func (p *Peer) fail(kind sourceKind, err error) {
	p.failures.Fail(kind, err)
}

// failOperation remembers a failure of an operation of the runtime.
//
// A context that ended is not a failure of the runtime: the watchdog bounds
// its work with a deadline and the round of the capture is cancelled when the
// runtime stops.
func (p *Peer) failOperation(kind sourceKind, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	p.fail(kind, err)
}

// heal ends the failure of the kind: an operation of that kind worked.
func (p *Peer) heal(kind sourceKind) {
	p.failures.Heal(kind)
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
