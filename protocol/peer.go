package protocol

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/failure"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// The kinds of the failures of a peer.
type peerKind int

const (
	// peerConnection is the kind of the failures of the connection to the
	// source.
	peerConnection peerKind = iota
)

// The errors of the full mode.
var (
	// errSnapshotInstalled reports that the copy of the full mode is
	// installed. The session of the peer ends and the peer comes back for
	// the next copy.
	errSnapshotInstalled = errors.New("protocol: the snapshot is installed")
	// errNoCopyNeeded reports that the full mode has nothing to fetch. The
	// session of the peer ends and the peer comes back later.
	errNoCopyNeeded = errors.New("protocol: the peer needs no snapshot")
)

// Peer dials the source and applies the segments it pushes.
//
// The peer starts the connection, because the durable applied sequence and
// the pause live on its side. A connection that breaks is opened again with
// a growing delay until it succeeds.
type Peer struct {
	cfg  Config
	sink SegmentSink

	// snapSink is the sink that takes a snapshot. It is nil when the sink
	// does not implement one.
	snapSink SnapshotSink

	mu       sync.Mutex
	sess     *peerSession
	paused   bool
	pauseAck bool
	pauseSeq uint64

	// failures holds the failures of the peer that are not over yet.
	failures failure.Tracker[peerKind]

	// attempts counts the connections the peer opened.
	attempts uint64
	// corruptSegments counts the segments that did not hold what they
	// said.
	corruptSegments uint64

	// sourceEpoch is the generation of the stream the source is part of.
	sourceEpoch uint64

	// lastAck is the time of the last acknowledgement the peer sent.
	lastAck time.Time

	pauseMu sync.Mutex
}

// NewPeer creates a peer that applies the segments of the source.
//
// The peer needs a name: the source writes the acknowledgement of the peer
// into a file of its name and it checks the name against the list of the
// peers that may connect.
func NewPeer(cfg Config, sink SegmentSink) (*Peer, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if !validPeerID(cfg.PeerID) {
		return nil, fmt.Errorf("protocol: the name of the peer %q is not a valid name", cfg.PeerID)
	}
	if sink == nil {
		return nil, errors.New("protocol: the segment sink is nil")
	}
	b := &Peer{cfg: cfg, sink: sink}
	if s, ok := sink.(SnapshotSink); ok {
		b.snapSink = s
	}
	if cfg.Mode == ModeFull && b.snapSink == nil {
		return nil, errors.New("protocol: a full peer needs a sink that takes a snapshot")
	}
	return b, nil
}

// Run dials the source and applies the segments it pushes until the context
// is done.
//
// The peer opens the connection again when it breaks. The delay grows
// with every attempt and is capped at the maximum of the configuration. A
// connection that needs a new snapshot ends the run with ErrResyncRequired.
//
// A full peer takes a copy of the database on every connection: the session
// ends when the copy is installed and the peer comes back after the refresh
// interval of the configuration.
func (b *Peer) Run(ctx context.Context, addr string) error {
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		started := time.Now()
		handshaked := false
		var err error
		if b.cfg.Mode == ModeFull && !b.needsSnapshot() {
			// The full mode has nothing to fetch: the peer waits for its
			// sink and it does not open a connection.
			err = errNoCopyNeeded
		} else {
			handshaked, err = b.runSession(ctx, addr)
		}
		switch {
		case errors.Is(err, errSnapshotInstalled):
			// The copy is installed: the peer waits for the next one and
			// the delay of the attempts starts over.
			b.setLastError(nil)
			attempt = 0
			if err := sleep(ctx, b.cfg.RefreshInterval); err != nil {
				return err
			}
			continue
		case errors.Is(err, errNoCopyNeeded):
			// The full mode has nothing to fetch: the peer waits for its
			// sink and comes back later.
			err = nil
		case errors.Is(err, ErrResyncRequired):
			if b.cfg.Mode != ModeFull {
				return err
			}
			// A full peer takes a copy of the database on every connection:
			// the next connection gets a new copy.
			err = nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		b.setLastError(err)
		// A connection that lived longer than a heartbeat worked, the
		// delay starts over. A connection that breaks right away keeps
		// the delay growing.
		if handshaked && time.Since(started) >= b.cfg.HeartbeatInterval {
			attempt = 0
		}
		delay := backoffDelay(b.cfg.BackoffMin, b.cfg.BackoffMax, attempt)
		attempt++
		if err := sleep(ctx, delay); err != nil {
			return err
		}
	}
}

// setLastError remembers the error of the last connection.
//
// The error of a connection that ended the way it should is forgotten: it is
// not a failure of the peer.
func (b *Peer) setLastError(err error) {
	if err == nil {
		b.failures.Heal(peerConnection)
		return
	}
	b.failures.Fail(peerConnection, err)
}

// Epoch returns the generation of the stream the source is part of.
//
// It is zero when the source did not tell the epoch yet. The peer belongs
// to the epoch of the applied sequence of its sink, the caller keeps both
// together.
func (b *Peer) Epoch() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sourceEpoch
}

// setSourceEpoch records the generation of the stream the source is part of.
func (b *Peer) setSourceEpoch(epoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sourceEpoch = epoch
}

// setLastAck records the time of the last acknowledgement.
func (b *Peer) setLastAck(t time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lastAck = t
}

// LastError returns the failure of the peer that is not over yet.
//
// It is nil while the peer has no such failure: a connection that works again
// ends the failure of the connection that broke.
func (b *Peer) LastError() error {
	entry, ok := b.failures.Current()
	if !ok {
		return nil
	}
	return entry.Err
}

// LastErrorAt returns the time of the last failure of the peer.
//
// The time stays when the failure is over: it tells when the peer ran into
// trouble the last time.
func (b *Peer) LastErrorAt() time.Time {
	return b.failures.LastAt()
}

// LastAck returns the time of the last acknowledgement the peer sent.
//
// It is the time the source received the last sequence number of the peer.
func (b *Peer) LastAck() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastAck
}

// Connected reports whether the peer is on the line with the source.
//
// The peer is connected while its session runs: the handshake is over and
// the source pushes the segments of the stream.
func (b *Peer) Connected() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sess != nil
}

// Attempts returns the number of the connections the peer opened.
//
// Every dial is an attempt, a connection that fails the handshake as well.
// The count starts over with every run of the process.
func (b *Peer) Attempts() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.attempts
}

// CorruptSegments returns the number of the segments that did not hold what
// they said.
//
// A segment that does not hold its content ends the session: the stream of
// the segments is not continuous any more and the peer needs a new
// baseline.
func (b *Peer) CorruptSegments() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.corruptSegments
}

// noteAttempt counts a connection the peer opened.
func (b *Peer) noteAttempt() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempts++
}

// noteCorruptSegment counts a segment that did not hold what it said.
func (b *Peer) noteCorruptSegment() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.corruptSegments++
}

// isPaused reports whether the peer is paused.
func (b *Peer) isPaused() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.paused
}

// needsSnapshot reports whether the peer asks for a snapshot.
//
// A peer without a baseline asks for one, the source sends it instead of
// the segments of the stream. A full peer asks for a copy of the database on
// every connection: the sink decides when it is ready for it.
func (b *Peer) needsSnapshot() bool {
	return b.snapSink != nil && b.snapSink.NeedsSnapshot()
}

// Pause asks the source to stop pushing segments.
//
// The call waits for the answer of the source. A pause that is already
// running returns without an error. A pause that is asked for while the
// peer is not connected is remembered, the source is paused again as soon
// as the connection is open.
//
// The peer stops applying the segments it receives as soon as the pause is
// asked for: the segments that arrive while the pause runs are skipped and
// the source sends them again after the resume.
//
// A pause that the source does not answer leaves the peer paused. The
// segments that were skipped are sent again after the resume, the peer
// does not lose them.
func (b *Peer) Pause(ctx context.Context, appliedSeq uint64) error {
	b.pauseMu.Lock()
	defer b.pauseMu.Unlock()
	b.mu.Lock()
	sess := b.sess
	if b.paused && b.pauseAck {
		b.mu.Unlock()
		return nil
	}
	b.paused = true
	b.pauseSeq = appliedSeq
	b.mu.Unlock()
	if sess == nil {
		return nil
	}
	if err := sess.pause(ctx, appliedSeq); err != nil {
		return err
	}
	b.mu.Lock()
	b.pauseAck = true
	b.mu.Unlock()
	return nil
}

// Resume tells the source to push segments again.
//
// The source continues after the sequence number the peer names. A resume
// that is asked for while the peer is not connected clears the pause, the
// source pushes again with the connection that is opened next.
func (b *Peer) Resume(ctx context.Context, appliedSeq uint64) error {
	b.pauseMu.Lock()
	defer b.pauseMu.Unlock()
	b.mu.Lock()
	sess := b.sess
	b.paused = false
	b.pauseAck = false
	b.pauseSeq = appliedSeq
	b.mu.Unlock()
	if sess == nil {
		return nil
	}
	return sess.conn.writeMessage(Resume{AppliedSeq: appliedSeq})
}

// runSession opens a connection and runs the session on it.
//
// It reports whether the handshake succeeded.
func (b *Peer) runSession(ctx context.Context, addr string) (bool, error) {
	b.noteAttempt()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return false, err
	}
	sess := &peerSession{
		b:        b,
		conn:     newConn(c, b.cfg.MaxFrameBytes, b.cfg.IdleTimeout),
		pausedCh: make(chan Paused, 1),
		done:     make(chan struct{}),
	}
	defer func() { _ = sess.conn.Close() }()
	defer b.clearSession(sess)

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sess.mu.Lock()
	sess.cancel = cancel
	sess.mu.Unlock()

	// The reader waits for the peer, the connection is closed when the
	// session ends so that the wait does not hold the session up.
	go func() {
		<-sctx.Done()
		_ = sess.conn.Close()
	}()

	if err := sess.handshake(ctx); err != nil {
		return false, err
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		sess.finish(sess.readLoop(sctx))
	}()
	go func() {
		defer wg.Done()
		sess.finish(sess.heartbeatLoop(sctx))
	}()

	// The source is paused again when the connection was opened while the
	// peer was paused.
	sess.b.mu.Lock()
	paused := sess.b.paused
	pauseSeq := sess.b.pauseSeq
	sess.b.mu.Unlock()
	if paused {
		if err := sess.pause(sctx, pauseSeq); err != nil {
			sess.finish(err)
		} else {
			sess.b.mu.Lock()
			sess.b.pauseAck = true
			sess.b.mu.Unlock()
		}
	}

	wg.Wait()
	return true, sess.errLocked()
}

// clearSession forgets the session when it is over.
//
// The pause stays: the source is paused again as soon as the connection is
// open again.
func (b *Peer) clearSession(sess *peerSession) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sess == sess {
		b.sess = nil
	}
}

// peerSession is the session of one connection of the peer.
type peerSession struct {
	b    *Peer
	conn *conn

	mu      sync.Mutex
	applied uint64
	epoch   uint64
	err     error
	resync  error

	// snapWriter receives the bytes of the snapshot. It is set when the
	// manifest of the snapshot arrives.
	snapWriter io.Writer
	// snapMeta is the manifest of the snapshot that is received.
	snapMeta SnapshotMeta
	// snapBytes is the number of bytes of the snapshot that arrived.
	snapBytes uint64

	cancel   context.CancelFunc
	once     sync.Once
	pausedCh chan Paused
	done     chan struct{}
}

// handshake sends the hello of the peer and reads the answer of the
// source.
func (sess *peerSession) handshake(ctx context.Context) error {
	applied, err := sess.b.sink.AppliedSeq(ctx)
	if err != nil {
		return err
	}
	token, err := LoadToken(sess.b.cfg.TokenFile)
	if err != nil {
		return err
	}
	nonce, err := newNonce()
	if err != nil {
		return err
	}
	hello := Hello{
		ProtocolVersion: ProtocolVersion,
		DatabaseID:      segment.DatabaseID(sess.b.cfg.DatabaseID),
		StreamID:        sess.b.cfg.StreamID,
		Epoch:           sess.b.sink.Epoch(),
		NeedsSnapshot:   sess.b.needsSnapshot(),
		Mode:            sess.b.cfg.Mode,
		PeerID:          sess.b.cfg.PeerID,
		AppliedSeq:      applied,
		Nonce:           nonce,
	}
	hello.MAC = clientMAC(token, nonce, hello.macPrefix())
	if err := sess.conn.writeMessage(hello); err != nil {
		return err
	}
	t, payload, err := sess.conn.readFrame()
	if err != nil {
		return err
	}
	switch t {
	case MsgHelloAck:
	case MsgResyncRequired:
		m, _ := decodeResyncRequired(payload)
		sess.b.setSourceEpoch(m.Epoch)
		return fmt.Errorf("%w: the source asks for a new snapshot: %s", ErrResyncRequired, m.Reason)
	case MsgError:
		m, _ := decodeError(payload)
		return fmt.Errorf("protocol: the source sent an error: %s", m.Message)
	default:
		return fmt.Errorf("%w: the answer of the source is %s", ErrInvalidFrame, t)
	}
	ack, err := decodeHelloAck(payload)
	if err != nil {
		return err
	}
	if ack.ProtocolVersion != ProtocolVersion {
		return fmt.Errorf("protocol: the source speaks the protocol version %d", ack.ProtocolVersion)
	}
	if !macEqual(ack.MAC, serverMAC(token, nonce, ack.Nonce, ack.macPrefix())) {
		return errors.New("protocol: the token does not match")
	}
	if ack.ResumeSeq != hello.AppliedSeq {
		return fmt.Errorf("protocol: the source continues after %d, the peer applied %d", ack.ResumeSeq, hello.AppliedSeq)
	}
	sess.mu.Lock()
	sess.applied = applied
	sess.epoch = ack.Epoch
	sess.mu.Unlock()
	sess.b.mu.Lock()
	sess.b.sourceEpoch = ack.Epoch
	sess.b.sess = sess
	sess.b.mu.Unlock()
	// The peer is on the line: the failure of the connection that broke is
	// over.
	sess.b.failures.Heal(peerConnection)
	if sess.b.cfg.Mode == ModeFull && !sess.b.needsSnapshot() {
		// The sink stopped wanting a copy while the connection was opened:
		// the session ends and the peer comes back later.
		return errNoCopyNeeded
	}
	return sess.conn.writeMessage(FlowControl{MaxUnackedBytes: uint64(sess.b.cfg.MaxUnackedBytes)})
}

// finish records the error the session ended with and closes the connection.
func (sess *peerSession) finish(err error) {
	if err == nil {
		err = errSessionEnded
	}
	sess.once.Do(func() {
		sess.mu.Lock()
		sess.err = err
		cancel := sess.cancel
		sess.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		_ = sess.conn.Close()
		close(sess.done)
	})
	// A resync matters more than an error of the transport: the peer may
	// close the connection while the message that asks for the snapshot is
	// read, and the write of the answer may fail first.
	if errors.Is(err, ErrResyncRequired) {
		sess.mu.Lock()
		sess.resync = err
		sess.mu.Unlock()
	}
}

// errLocked returns the error the session ended with.
func (sess *peerSession) errLocked() error {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.resync != nil {
		return sess.resync
	}
	if sess.err == nil {
		return errSessionEnded
	}
	return sess.err
}

// readLoop reads the messages of the source.
func (sess *peerSession) readLoop(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		t, payload, err := sess.conn.readFrame()
		if err != nil {
			if errors.Is(err, ErrInvalidFrame) {
				_ = sess.conn.writeMessage(Error{Code: CodeProtocol, Message: "the frame is not a frame of the protocol"})
			}
			return err
		}
		switch t {
		case MsgBatch:
			if sess.b.isPaused() {
				// The peer is paused, the segments that arrive are
				// skipped. The source sends them again after the resume.
				continue
			}
			m, err := decodeBatch(payload)
			if err != nil {
				return err
			}
			if err := sess.applyBatch(ctx, m); err != nil {
				return err
			}
		case MsgSnapshotMeta:
			m, err := decodeSnapshotMeta(payload)
			if err != nil {
				return err
			}
			if err := sess.beginSnapshot(ctx, m); err != nil {
				return err
			}
		case MsgSnapshotData:
			if err := sess.writeSnapshotData(ctx, payload); err != nil {
				return err
			}
		case MsgHeartbeat:
			if _, err := decodeHeartbeat(payload); err != nil {
				return err
			}
			// The heartbeat is not answered. Both sides send their own,
			// an answer would only bounce between them.
		case MsgPaused:
			m, err := decodePaused(payload)
			if err != nil {
				return err
			}
			select {
			case sess.pausedCh <- m:
			default:
			}
		case MsgError:
			m, _ := decodeError(payload)
			return fmt.Errorf("protocol: the source sent an error: %s", m.Message)
		case MsgResyncRequired:
			m, _ := decodeResyncRequired(payload)
			sess.b.setSourceEpoch(m.Epoch)
			return fmt.Errorf("%w: the source asks for a new snapshot: %s", ErrResyncRequired, m.Reason)
		default:
			_ = sess.conn.writeMessage(Error{Code: CodeProtocol, Message: fmt.Sprintf("the message %s is not expected", t)})
			return fmt.Errorf("%w: the message %s is not expected", ErrInvalidFrame, t)
		}
	}
}

// heartbeatLoop keeps the connection alive and holds the window of the
// source.
func (sess *peerSession) heartbeatLoop(ctx context.Context) error {
	ticker := time.NewTicker(sess.b.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sess.done:
			return sess.errLocked()
		case <-ticker.C:
			if err := sess.conn.writeMessage(Heartbeat{UnixMillis: uint64(time.Now().UnixMilli())}); err != nil {
				return err
			}
			if err := sess.conn.writeMessage(FlowControl{MaxUnackedBytes: uint64(sess.b.cfg.MaxUnackedBytes)}); err != nil {
				return err
			}
		}
	}
}

// beginSnapshot starts the installation of a snapshot.
//
// The manifest of the snapshot names the sequence number the snapshot is
// bound to and the size of its file. The bytes of the file follow in parts.
func (sess *peerSession) beginSnapshot(ctx context.Context, meta SnapshotMeta) error {
	if sess.b.snapSink == nil {
		return fmt.Errorf("%w: the peer does not take a snapshot", ErrInvalidMessage)
	}
	w, err := sess.b.snapSink.BeginSnapshot(ctx, meta)
	if err != nil {
		return err
	}
	sess.mu.Lock()
	sess.snapWriter = w
	sess.snapMeta = meta
	sess.snapBytes = 0
	sess.mu.Unlock()
	return nil
}

// writeSnapshotData writes a part of the file of the snapshot.
//
// The snapshot is installed when the last byte of the file arrived. The
// peer acknowledges the baseline sequence of the snapshot, the source
// continues with the transactions that follow it.
func (sess *peerSession) writeSnapshotData(ctx context.Context, data []byte) error {
	sess.mu.Lock()
	w := sess.snapWriter
	sess.mu.Unlock()
	if w == nil {
		return fmt.Errorf("%w: the bytes of the snapshot came before its manifest", ErrInvalidMessage)
	}
	n, err := w.Write(data)
	if err != nil {
		return err
	}
	sess.mu.Lock()
	sess.snapBytes += uint64(n)
	complete := sess.snapBytes == sess.snapMeta.Bytes
	sess.mu.Unlock()
	if !complete {
		return nil
	}
	if err := sess.b.snapSink.CommitSnapshot(ctx); err != nil {
		return err
	}
	sess.mu.Lock()
	sess.applied = sess.snapMeta.BaselineSeq
	sess.epoch = sess.snapMeta.Epoch
	sess.snapWriter = nil
	sess.mu.Unlock()
	sess.b.setLastAck(time.Now())
	if err := sess.conn.writeMessage(Ack{AppliedSeq: sess.appliedLocked(), Epoch: sess.epochLocked()}); err != nil {
		return err
	}
	if sess.b.cfg.Mode == ModeFull {
		// The copy of the full mode is installed: the session ends and the
		// peer comes back for the next copy.
		return errSnapshotInstalled
	}
	return nil
}

// applyBatch applies the segments of a batch.
//
// Every segment is acknowledged when it is applied. A segment that was
// applied already is acknowledged again without being applied. The peer
// stops at the segment it is paused at: the segments that follow it are
// sent again after the resume.
func (sess *peerSession) applyBatch(ctx context.Context, b Batch) error {
	for _, raw := range b.Segments {
		if sess.b.isPaused() {
			return nil
		}
		// The payload of the frame holds the bytes of the segment, the
		// segment cannot reach into the next one.
		seg, err := segment.Read(bytes.NewReader(raw))
		if err != nil {
			sess.b.noteCorruptSegment()
			sess.sendResync(ResyncCorrupt, sess.epochLocked(), 0)
			return fmt.Errorf("%w: the segment does not hold what it says: %v", ErrResyncRequired, err)
		}
		if seg.Header.DatabaseID != segment.DatabaseID(sess.b.cfg.DatabaseID) {
			sess.sendResync(ResyncIdentity, seg.Header.Epoch, seg.Header.SeqStart)
			return fmt.Errorf("%w: the segment belongs to another database", ErrResyncRequired)
		}
		if seg.Header.Epoch != sess.epochLocked() {
			sess.sendResync(ResyncEpochMismatch, seg.Header.Epoch, seg.Header.SeqStart)
			return fmt.Errorf("%w: the epoch of the segment is %d, the epoch of the peer is %d", ErrResyncRequired, seg.Header.Epoch, sess.epochLocked())
		}
		applied, err := sess.applySegment(ctx, seg)
		if err != nil {
			return err
		}
		// The transactions of the segment are durable before the peer
		// acknowledges them: the acknowledgement means that the sequence
		// number it names is persisted.
		if f, ok := sess.b.sink.(Flusher); ok {
			if err := f.Flush(ctx); err != nil {
				return err
			}
		}
		sess.b.setLastAck(time.Now())
		if err := sess.conn.writeMessage(Ack{AppliedSeq: applied, Epoch: sess.epochLocked()}); err != nil {
			return err
		}
	}
	return nil
}

// applySegment applies the transactions of a segment that were not applied
// yet.
//
// The transactions up to the applied sequence are skipped, a segment that was
// applied already is not applied again.
func (sess *peerSession) applySegment(ctx context.Context, seg *segment.Segment) (uint64, error) {
	applied := sess.appliedLocked()
	if seg.Header.SeqStart > applied+1 {
		sess.sendResync(ResyncGap, seg.Header.Epoch, seg.Header.SeqStart)
		return applied, fmt.Errorf("%w: the segment starts at %d, the peer applied %d", ErrResyncRequired, seg.Header.SeqStart, applied)
	}
	for _, tx := range seg.Txs {
		if tx.Seq <= applied {
			continue
		}
		if tx.Seq != applied+1 {
			sess.sendResync(ResyncGap, seg.Header.Epoch, tx.Seq)
			return applied, fmt.Errorf("%w: the transaction %d does not follow %d", ErrResyncRequired, tx.Seq, applied)
		}
		if err := sess.b.sink.Apply(ctx, tx); err != nil {
			return applied, err
		}
		applied = tx.Seq
	}
	sess.mu.Lock()
	sess.applied = applied
	sess.mu.Unlock()
	return applied, nil
}

// appliedLocked returns the sequence number the peer applied.
func (sess *peerSession) appliedLocked() uint64 {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.applied
}

// epochLocked returns the generation of the stream the peer is part of.
func (sess *peerSession) epochLocked() uint64 {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.epoch
}

// pause asks the source to stop pushing and waits for its answer.
func (sess *peerSession) pause(ctx context.Context, appliedSeq uint64) error {
	if err := sess.conn.writeMessage(Pause{AppliedSeq: appliedSeq}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-sess.done:
		return sess.errLocked()
	case <-sess.pausedCh:
		return nil
	}
}

// sendResync tells the source that a new snapshot is needed.
func (sess *peerSession) sendResync(reason ResyncReason, epoch, seq uint64) {
	_ = sess.conn.writeMessage(ResyncRequired{Reason: reason, Epoch: epoch, Seq: seq})
}

// backoffDelay returns the delay before the next connection attempt.
//
// The delay doubles with every attempt and is capped at max. The jitter
// keeps the peers of a deployment from reconnecting at the same time.
func backoffDelay(min, max time.Duration, attempt int) time.Duration {
	d := min
	for i := 0; i < attempt && d < max; i++ {
		if d > max/2 {
			d = max
			break
		}
		d *= 2
	}
	if d > max {
		d = max
	}
	d += time.Duration(rand.Int64N(int64(d/2) + 1))
	if d > max {
		d = max
	}
	return d
}

// sleep waits for the duration or until the context is done.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
