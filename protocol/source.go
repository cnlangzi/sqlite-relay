package protocol

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/failure"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// The kinds of the failures of a source.
type sourceKind int

const (
	// sourceConnection is the kind of the failures of the connections of the
	// peers.
	sourceConnection sourceKind = iota
)

// errSessionEnded reports that the session of a connection is over.
var errSessionEnded = errors.New("protocol: the session ended")

// errSessionClosed reports that the source ended the session on its own.
//
// The source closes the sessions when it stops the relay: the peer that was
// on the line sees the connection go away and it comes back later.
var errSessionClosed = errors.New("protocol: the source closed the session")

// pollInterval is the time the source waits before it asks the segment
// source for segments again.
const pollInterval = 50 * time.Millisecond

// PeerAck is the acknowledgement of a peer.
//
// The acknowledgement belongs to the generation of the stream it was made in.
// It does not count when the stream of the source moved on: the peer has to
// acknowledge the new stream.
type PeerAck struct {
	// ID is the name of the peer.
	ID string
	// Seq is the highest sequence number the peer applied and persisted.
	Seq uint64
	// Epoch is the generation of the stream the sequence number belongs to.
	Epoch uint64
	// Mode is the mode the peer joined in. A full peer does not consume the
	// increments of the stream: its sequence number says nothing about them.
	Mode Mode
	// UpdatedAt is the time of the last acknowledgement of the peer.
	UpdatedAt time.Time
}

// Source accepts the connections of the peers and pushes the segments of
// the spool.
//
// Every peer runs in a session of its own. The peers do not hold each other
// back: a peer that is slow or that is gone does not stop the others.
type Source struct {
	cfg Config
	src SegmentSource

	// provider produces the snapshot a peer asks for. It is nil when the
	// source cannot produce one.
	provider SnapshotProvider

	mu sync.Mutex
	// peers holds the acknowledgement of every peer that showed up.
	peers map[string]PeerAck
	// byPeer holds the session of every peer that is on the line. A peer has
	// one session per lane: a lane that comes back takes over from the
	// session the lane had.
	byPeer map[sessionKey]*sourceSession
	// live holds the session of every connection that runs. A connection
	// that did not finish its handshake is in the list as well: the source
	// closes it when it ends the sessions.
	live map[*sourceSession]struct{}
	// nextID names the sessions: a peer that comes back takes the place of
	// the session it had and the two are told apart.
	nextID uint64
	// transfers holds the snapshot of every peer that downloads one.
	transfers map[string]*snapshotTransfer
	// pending holds the snapshot that is being produced for a peer.
	pending map[string]*pendingTransfer

	// failures holds the failures of the source that are not over yet.
	failures failure.Tracker[sourceKind]
	// sessions counts the sessions the source accepted.
	sessions uint64
	// resyncs counts the resyncs the source asked the peers for.
	resyncs uint64

	// wg counts the sessions that run now.
	wg sync.WaitGroup
}

// NewSource creates a source that pushes the segments of src.
func NewSource(cfg Config, src SegmentSource) (*Source, error) {
	return NewSourceWithSnapshot(cfg, src, nil)
}

// NewSourceWithSnapshot creates a source that pushes the segments of src and
// that sends a snapshot to a peer that asks for one.
//
// The provider is nil when the source cannot produce a snapshot. A peer
// that asks for one is answered with an error.
func NewSourceWithSnapshot(cfg Config, src SegmentSource, provider SnapshotProvider) (*Source, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, errors.New("protocol: the segment source is nil")
	}
	return &Source{
		cfg:       cfg,
		src:       src,
		provider:  provider,
		peers:     map[string]PeerAck{},
		byPeer:    map[sessionKey]*sourceSession{},
		live:      map[*sourceSession]struct{}{},
		transfers: map[string]*snapshotTransfer{},
		pending:   map[string]*pendingTransfer{},
	}, nil
}

// AppliedSeq returns the sequence number every peer acknowledged.
//
// It is the lowest sequence number the peers applied and persisted: the stream
// is caught up when the slowest peer caught up.
//
// It is zero when no peer acknowledged anything yet. A peer whose
// acknowledgement belongs to another generation of the stream counts as zero:
// the number of the old stream says nothing about the segments of the new one
// and it may not be used to collect them.
func (s *Source) AppliedSeq() uint64 {
	seqs := s.PeerSeqs()
	if len(seqs) == 0 {
		return 0
	}
	min := uint64(math.MaxUint64)
	for _, seq := range seqs {
		if seq < min {
			min = seq
		}
	}
	return min
}

// PeerSeqs returns the sequence number every peer acknowledged.
//
// The key of the map is the name of the peer. The number of a peer whose
// acknowledgement belongs to another generation of the stream is zero. A full
// peer does not consume the increments of the stream: it is not in the map.
func (s *Source) PeerSeqs() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	epoch := s.src.Epoch()
	out := make(map[string]uint64, len(s.peers))
	for id, ack := range s.peers {
		if ack.Mode == ModeFull {
			continue
		}
		if ack.Epoch != epoch {
			out[id] = 0
			continue
		}
		out[id] = ack.Seq
	}
	return out
}

// PeerAcks returns the acknowledgement of every peer the source knows.
//
// The acknowledgement holds the generation of the stream it was made in: it
// does not count when the stream of the source moved on.
func (s *Source) PeerAcks() []PeerAck {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PeerAck, 0, len(s.peers))
	for _, ack := range s.peers {
		out = append(out, ack)
	}
	slices.SortFunc(out, func(a, b PeerAck) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// LastError returns the failure of the source that is not over yet.
//
// It is nil while the source has no such failure: a peer that is on the line
// again ends the failure of the connection that broke.
func (s *Source) LastError() error {
	entry, ok := s.failures.Current()
	if !ok {
		return nil
	}
	return entry.Err
}

// LastErrorAt returns the time of the last failure of the source.
//
// The time stays when the failure is over: it tells when the source ran into
// trouble the last time.
func (s *Source) LastErrorAt() time.Time {
	return s.failures.LastAt()
}

// Connected reports whether a peer is on the line.
//
// The source serves every peer that connects: a peer is connected while its
// session runs, the handshake is over and the source pushes the segments of
// the stream.
func (s *Source) Connected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byPeer) > 0
}

// ConnectedPeers returns the names of the peers that are on the line.
//
// The names are sorted and every name is in the list once: a peer that comes
// back takes the place of the session it had. The list is empty when no peer
// is on the line.
func (s *Source) ConnectedPeers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]struct{}{}
	for key := range s.byPeer {
		seen[key.peerID] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// Sessions returns the number of the sessions the source accepted.
//
// A session that failed the handshake is a session as well: the peer was
// on the line. The count starts over with every run of the process.
func (s *Source) Sessions() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions
}

// Resyncs returns the number of the resyncs the source asked the peers
// for.
//
// A resync tells the peer that it needs a new baseline: the stream of the
// segments is not continuous any more.
func (s *Source) Resyncs() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resyncs
}

// Serve accepts the connections of the peers.
//
// Every connection runs in a goroutine of its own: a peer that does not move
// does not hold the other peers back. A connection that failed is ended and
// the next one is accepted. A connection that needs a new snapshot does not
// end the serve: the peer asks for a snapshot in the hello of its next
// connection and the source sends it.
//
// The serve ends when the context is done or when the listener fails. The
// sessions that run now end with it.
func (s *Source) Serve(ctx context.Context, ln net.Listener) error {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-stop:
		}
	}()
	for {
		c, err := ln.Accept()
		if err != nil {
			cancel()
			s.wg.Wait()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		s.noteSession()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			// The source remembers the error of the session.
			_ = s.serveConn(sctx, c)
		}()
	}
}

// serveConn runs the session of one connection.
func (s *Source) serveConn(ctx context.Context, c net.Conn) error {
	sess := &sourceSession{
		src:  s,
		conn: newConn(c, s.cfg.MaxFrameBytes, s.cfg.IdleTimeout),
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	s.mu.Lock()
	s.nextID++
	sess.id = s.nextID
	s.mu.Unlock()
	s.addSession(sess)
	defer s.clearSession(sess)
	defer func() { _ = sess.conn.Close() }()
	err := sess.run(ctx)
	if err != nil && !s.replaced(sess) {
		s.failures.Fail(sourceConnection, err)
	}
	return err
}

// replaced reports whether a newer session of the peer took over.
//
// The session that was replaced does not report a failure: the peer is on the
// line with the newer session and its failure is the one that counts.
func (s *Source) replaced(sess *sourceSession) bool {
	if sess.peerID == "" {
		// The session did not prove itself: it never served a peer.
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byPeer[sess.key()] != sess
}

// addSession remembers the session of a connection that runs.
//
// A connection that did not finish its handshake is in the list as well: the
// source closes every connection when it ends the sessions.
func (s *Source) addSession(sess *sourceSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live[sess] = struct{}{}
}

// noteSession counts a session the source accepted.
func (s *Source) noteSession() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions++
}

// setSession remembers the session of a peer.
//
// The session the peer had before is ended: the peer is on the line once.
func (s *Source) setSession(sess *sourceSession) {
	s.mu.Lock()
	key := sess.key()
	old := s.byPeer[key]
	s.byPeer[key] = sess
	s.mu.Unlock()
	if old != nil {
		old.end()
	}
}

// clearSession forgets the session when it is over.
func (s *Source) clearSession(sess *sourceSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.live, sess)
	if s.byPeer[sess.key()] == sess {
		delete(s.byPeer, sess.key())
	}
	if t := sess.transfer; t != nil {
		if t.active[sess.lane] == sess {
			delete(t.active, sess.lane)
			if int(sess.lane) < len(t.lanesList) {
				t.lanesList[sess.lane].transferring = false
			}
		}
		s.armIdleLocked(t)
	}
}

// CloseSessions ends every session that runs.
//
// The context of the session is cancelled and the connection is closed: a
// write that blocks in the kernel does not wait for the context of the
// session.
func (s *Source) CloseSessions(reason string) {
	s.mu.Lock()
	sessions := make([]*sourceSession, 0, len(s.live))
	for sess := range s.live {
		sessions = append(sessions, sess)
	}
	s.mu.Unlock()
	for _, sess := range sessions {
		sess.close(reason)
	}
}

// ClosePeer ends the session of the peer with the given name.
//
// The session that is closed is the one that is on the line: a peer that came
// back took the place of the session it had and the new one is the session of
// the peer.
//
// A decision that was made on an older session may not close the session that
// is on the line now: use CloseSession with the identity of the session the
// decision was made on.
func (s *Source) ClosePeer(peerID, reason string) {
	s.mu.Lock()
	var sessions []*sourceSession
	for key, sess := range s.byPeer {
		if key.peerID == peerID {
			sessions = append(sessions, sess)
		}
	}
	s.mu.Unlock()
	for _, sess := range sessions {
		sess.close(reason)
	}
}

// SessionID returns the identity of the session of the peer.
//
// The identity tells the sessions of the same peer apart.
func (s *Source) SessionID(peerID string) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.byPeer[sessionKey{peerID: peerID}]
	if sess == nil {
		return 0, false
	}
	return sess.id, true
}

// CloseSession ends the session with the given identity.
//
// The session that is closed is the one that was observed: a peer that came
// back in the meantime took the place of the session it had and it is not
// closed.
func (s *Source) CloseSession(id uint64, reason string) {
	s.mu.Lock()
	var sess *sourceSession
	for _, cur := range s.byPeer {
		if cur.id == id {
			sess = cur
			break
		}
	}
	s.mu.Unlock()
	if sess == nil {
		return
	}
	sess.close(reason)
}

// SessionIDs returns the identities of the sessions of the peer.
//
// A peer has one session per lane. The identities tell the sessions of the
// same peer apart: a session that was replaced is not closed.
func (s *Source) SessionIDs(peerID string) []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []uint64
	for key, sess := range s.byPeer {
		if key.peerID == peerID {
			out = append(out, sess.id)
		}
	}
	return out
}

// SnapshotSession describes a lane of a snapshot transfer.
type SnapshotSession struct {
	// ID is the identity of the session of the lane.
	ID uint64
	// PeerID is the name of the peer the lane serves.
	PeerID string
	// Mode is the mode the peer joined in. A peer of the full mode takes a
	// copy of the primary database: it consumes no segment of the stream and
	// its baseline is of no use to the collection.
	Mode Mode
	// Epoch is the generation of the stream the baseline belongs to.
	Epoch uint64
	// BaselineSeq is the sequence number of the last transaction the
	// snapshot holds.
	BaselineSeq uint64
	// Lane is the number of the lane of the transfer.
	Lane uint8
	// Lanes is the number of the lanes of the transfer.
	Lanes int
	// Bytes is the size of the file of the snapshot.
	Bytes uint64
	// Transferring reports that the session of the lane is on the line.
	// The peer holds the baseline when it installed the snapshot.
	Transferring bool
	// Transferred is the number of bytes of the lane that are on the disk
	// of the peer. The number tells a download that moves from one that
	// stands still.
	Transferred uint64
}

// SnapshotSessions returns the lanes of the snapshots that transfer a
// snapshot.
//
// The baseline of a lane is the boundary of the snapshot it transfers: the
// segments below it are of no use to the peer, the snapshot holds them.
//
// The baseline belongs to the transfer: it is not the acknowledgement of the
// peer and it is not written to the disk.
func (s *Source) SnapshotSessions() []SnapshotSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SnapshotSession, 0)
	for _, t := range s.transfers {
		for _, lane := range t.lanesList {
			if !lane.attached {
				continue
			}
			out = append(out, SnapshotSession{
				ID:           lane.sessionID,
				PeerID:       t.peerID,
				Mode:         t.mode,
				Epoch:        t.meta.Epoch,
				BaselineSeq:  t.meta.BaselineSeq,
				Lane:         lane.index,
				Lanes:        int(t.lanes),
				Bytes:        t.meta.Bytes,
				Transferring: lane.transferring,
				Transferred:  lane.transferred(),
			})
		}
	}
	slices.SortFunc(out, func(a, b SnapshotSession) int {
		if c := cmp.Compare(a.PeerID, b.PeerID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Lane, b.Lane); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

// noteResync counts a resync the source asked the peer for.
func (s *Source) noteResync() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resyncs++
}

// allowed reports whether the peer may connect.
func (s *Source) allowed(peerID string) bool {
	if len(s.cfg.AllowedPeers) == 0 {
		return true
	}
	return slices.Contains(s.cfg.AllowedPeers, peerID)
}

// validPeerID reports whether the name of a peer may be used.
//
// The name of a peer is the name of the file that holds its acknowledgement:
// it may not be empty and it may not name a file outside of the directory of
// the acknowledgements.
func validPeerID(peerID string) bool {
	if peerID == "" || peerID == "." || peerID == ".." {
		return false
	}
	return !strings.ContainsAny(peerID, `/\`)
}

// setAck records the sequence number a peer applied.
//
// The epoch is the generation of the stream the sequence number belongs to.
// The acknowledgement of a session that a newer session of the same peer took
// over from is ignored.
func (s *Source) setAck(sess *sourceSession, epoch, seq uint64) {
	if sess.lane != 0 {
		// The acknowledgement of the peer belongs to the session of the
		// side that carries the stream: a lane that is not the first one
		// does not write it.
		return
	}
	mode := sess.modeLocked()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byPeer[sess.key()] != sess {
		return
	}
	s.peers[sess.peerID] = PeerAck{
		ID:        sess.peerID,
		Seq:       seq,
		Epoch:     epoch,
		Mode:      mode,
		UpdatedAt: time.Now(),
	}
}

// inflight is a segment the source sent and that the peer did not
// acknowledge yet.
type inflight struct {
	// seqEnd is the last sequence number of the segment.
	seqEnd uint64
	// bytes is the size of the segment.
	bytes int64
}

// sourceSession is the session of one connection of the source.
type sourceSession struct {
	src  *Source
	conn *conn

	// id names the session. The identity tells the sessions of the same peer
	// apart: a decision that was made on one of them may not close the
	// other.
	id uint64

	// peerID is the name of the peer the session serves.
	peerID string

	// mode is the mode the peer joined in.
	mode Mode

	mu        sync.Mutex
	applied   uint64
	epoch     uint64
	limit     int64
	unacked   int64
	pending   []inflight
	paused    bool
	pausedAck bool
	sent      uint64
	fetched   uint64
	lastSent  uint64
	err       error
	resync    error

	// needsSnapshot tells the session that the peer asked for a snapshot
	// and that the session is a lane of the download.
	needsSnapshot bool
	// lane is the number of the lane of the snapshot download.
	lane uint8
	// lanes is the number of the lanes of the snapshot download.
	lanes uint8
	// snapshotOffset is the offset the lane continues at.
	snapshotOffset uint64
	// snapshotEpoch, snapshotBaselineSeq, snapshotBytes and
	// snapshotChecksum describe the partial snapshot the peer holds.
	snapshotEpoch       uint64
	snapshotBaselineSeq uint64
	snapshotBytes       uint64
	snapshotChecksum    [checksumSize]byte
	// transfer is the snapshot transfer the session is a lane of.
	transfer *snapshotTransfer

	// resetQueue tells the send loop that the segments it fetched are
	// not the ones the source continues with.
	resetQueue bool

	cancel context.CancelFunc
	once   sync.Once
	wake   chan struct{}
	done   chan struct{}
}

// run performs the handshake and the session of the connection.
func (sess *sourceSession) run(ctx context.Context) error {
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
		return err
	}
	// The peer is on the line: the failure of the connection that broke is
	// over.
	sess.src.failures.Heal(sourceConnection)
	if sess.needsSnapshotLocked() {
		return sess.runSnapshotLane(sctx)
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		sess.finish(sess.readLoop(sctx))
	}()
	go func() {
		defer wg.Done()
		sess.finish(sess.sendLoop(sctx))
	}()
	go func() {
		defer wg.Done()
		sess.finish(sess.heartbeatLoop(sctx))
	}()
	wg.Wait()
	return sess.errLocked()
}

// finish records the error the session ended with and closes the connection.
func (sess *sourceSession) finish(err error) {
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
func (sess *sourceSession) errLocked() error {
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

// end closes the session.
//
// The session of a peer that came back is ended: the peer is on the line
// once.
func (sess *sourceSession) end() {
	sess.mu.Lock()
	cancel := sess.cancel
	sess.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// close ends the session and its connection.
//
// The context of the session is cancelled and the connection is closed: a
// write that blocks in the kernel does not wait for the context of the
// session.
func (sess *sourceSession) close(reason string) {
	sess.mu.Lock()
	cancel := sess.cancel
	sess.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	_ = sess.conn.Close()
	sess.finish(fmt.Errorf("%w: %s", errSessionClosed, reason))
}

// key returns the key of the session in the registry of the source.
func (sess *sourceSession) key() sessionKey {
	return sessionKey{peerID: sess.peerID, lane: sess.lane}
}

// runSnapshotLane serves one lane of a snapshot download.
//
// The session reads the messages of the peer and sends the manifest and the
// range of the lane. The session ends when the range is sent: the peer opens
// a new session for the increments of the stream after the snapshot is
// installed.
func (sess *sourceSession) runSnapshotLane(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		sess.finish(sess.readLoop(ctx))
	}()
	go func() {
		defer wg.Done()
		sess.finish(sess.heartbeatLoop(ctx))
	}()
	err := sess.snapshotLaneSend(ctx)
	// The lane is over when the bytes of its range are on the line: the
	// connection is closed after the last frame. A lane that ends without
	// an error records the end of the session.
	sess.finish(err)
	wg.Wait()
	if err != nil && !errors.Is(err, errSessionEnded) {
		return err
	}
	return nil
}

// handshake reads the hello of the peer and answers it.
//
// Every check that fails ends the connection with an error message, no
// segment is pushed to a peer that did not prove itself.
func (sess *sourceSession) handshake(ctx context.Context) error {
	t, payload, err := sess.conn.readFrame()
	if err != nil {
		if errors.Is(err, ErrInvalidFrame) {
			sess.sendError(CodeProtocol, "the frame is not a frame of the protocol")
		}
		return err
	}
	if t != MsgHello {
		sess.sendError(CodeProtocol, "the first message is not a hello")
		return fmt.Errorf("%w: the first message is %s", ErrInvalidFrame, t)
	}
	// The version is the first field of the hello. It is read before the
	// payload is decoded: a peer of another version is told so instead of
	// getting a hello that does not parse.
	if len(payload) < 4 {
		sess.sendError(CodeVersion, "the hello is too short")
		return fmt.Errorf("%w: the hello is %d bytes", ErrInvalidFrame, len(payload))
	}
	if v := binary.BigEndian.Uint32(payload[:4]); v != ProtocolVersion {
		sess.sendError(CodeVersion, fmt.Sprintf("the protocol version %d is not supported", v))
		return fmt.Errorf("protocol: the protocol version %d is not supported", v)
	}
	hello, err := decodeHello(payload)
	if err != nil {
		sess.sendError(CodeProtocol, "the hello is malformed")
		return err
	}
	if hello.ProtocolVersion != ProtocolVersion {
		sess.sendError(CodeVersion, fmt.Sprintf("the protocol version %d is not supported", hello.ProtocolVersion))
		return fmt.Errorf("protocol: the protocol version %d is not supported", hello.ProtocolVersion)
	}
	token, err := LoadToken(sess.src.cfg.TokenFile)
	if err != nil {
		sess.sendError(CodeAuth, "the token could not be read")
		return err
	}
	if !macEqual(hello.MAC, clientMAC(token, hello.Nonce, hello.macPrefix())) {
		sess.sendError(CodeAuth, "the token does not match")
		return errors.New("protocol: the token does not match")
	}
	if hello.Mode != ModeIncremental && hello.Mode != ModeFull {
		sess.sendError(CodeProtocol, "the mode of the peer is not a mode of the protocol")
		return fmt.Errorf("protocol: the mode %d is not a mode of the protocol", uint8(hello.Mode))
	}
	if !hello.NeedsSnapshot {
		if hello.Lane != 0 || hello.Lanes != 0 || hello.SnapshotOffset != 0 ||
			hello.SnapshotEpoch != 0 || hello.SnapshotBaselineSeq != 0 ||
			hello.SnapshotBytes != 0 || hello.SnapshotChecksum != ([checksumSize]byte{}) {
			sess.sendError(CodeProtocol, "the hello without a snapshot carries snapshot fields")
			return errors.New("protocol: the hello without a snapshot carries snapshot fields")
		}
	} else if hello.Lanes == 0 || hello.Lanes > MaxSnapshotLanes || hello.Lane >= hello.Lanes {
		sess.sendError(CodeProtocol, "the lanes of the snapshot are not valid")
		return fmt.Errorf("protocol: the lane %d of %d is not valid", hello.Lane, hello.Lanes)
	}
	if !validPeerID(hello.PeerID) {
		sess.sendError(CodeIdentity, "the name of the peer is not a valid name")
		return fmt.Errorf("protocol: the name of the peer %q is not a valid name", hello.PeerID)
	}
	if !sess.src.allowed(hello.PeerID) {
		sess.sendError(CodeIdentity, "the peer is not allowed to connect")
		return fmt.Errorf("protocol: the peer %q is not allowed to connect", hello.PeerID)
	}
	if hello.DatabaseID != segment.DatabaseID(sess.src.cfg.DatabaseID) {
		sess.sendError(CodeIdentity, "the database does not match")
		return errors.New("protocol: the database does not match")
	}
	if hello.StreamID != sess.src.cfg.StreamID {
		sess.sendError(CodeIdentity, "the stream does not match")
		return errors.New("protocol: the stream does not match")
	}
	// The peer proved itself. The source may have to prepare itself for
	// the peer before it answers: the epoch of the answer is the epoch the
	// callback left behind.
	if cb := sess.src.cfg.OnPeerConnected; cb != nil {
		if err := cb(ctx, hello.PeerID, hello.Mode); err != nil {
			sess.sendError(CodeProtocol, fmt.Sprintf("the source is not ready to serve the peer: %v", err))
			return fmt.Errorf("protocol: the source is not ready to serve the peer: %w", err)
		}
	}
	epoch := sess.src.src.Epoch()
	// A peer that asks for a snapshot has no stream yet. There is nothing
	// to compare the epoch and the applied sequence of the peer with, the
	// snapshot carries the epoch of the stream it is bound to. A full peer
	// has no stream at all: it never applies the increments of the stream.
	if !hello.NeedsSnapshot && hello.Mode != ModeFull {
		if hello.Epoch != epoch {
			sess.sendResync(ResyncEpochMismatch, epoch, hello.AppliedSeq)
			return fmt.Errorf("%w: the epoch of the peer is %d, the epoch of the source is %d", ErrResyncRequired, hello.Epoch, epoch)
		}
		if oldest := sess.src.src.OldestSeq(); oldest > hello.AppliedSeq+1 {
			sess.sendResync(ResyncGap, epoch, oldest)
			return fmt.Errorf("%w: the lowest sequence number of the source is %d, the peer applied %d", ErrResyncRequired, oldest, hello.AppliedSeq)
		}
	}
	nonce, err := newNonce()
	if err != nil {
		return err
	}
	ack := HelloAck{
		ProtocolVersion: ProtocolVersion,
		Epoch:           epoch,
		ResumeSeq:       hello.AppliedSeq,
		Nonce:           nonce,
	}
	ack.MAC = serverMAC(token, hello.Nonce, nonce, ack.macPrefix())
	if err := sess.conn.writeMessage(ack); err != nil {
		return err
	}
	sess.mu.Lock()
	sess.peerID = hello.PeerID
	sess.mode = hello.Mode
	sess.applied = hello.AppliedSeq
	sess.epoch = epoch
	sess.sent = hello.AppliedSeq
	sess.fetched = hello.AppliedSeq
	sess.limit = sess.src.cfg.MaxUnackedBytes
	sess.needsSnapshot = hello.NeedsSnapshot
	sess.lane = hello.Lane
	sess.lanes = hello.Lanes
	sess.snapshotOffset = hello.SnapshotOffset
	sess.snapshotEpoch = hello.SnapshotEpoch
	sess.snapshotBaselineSeq = hello.SnapshotBaselineSeq
	sess.snapshotBytes = hello.SnapshotBytes
	sess.snapshotChecksum = hello.SnapshotChecksum
	sess.mu.Unlock()
	// The peer proved itself: it is on the line.
	sess.src.setSession(sess)
	// The peer told the source where it is: the acknowledgement of the peer
	// starts there. A peer that asks for a snapshot has no stream yet: the
	// sequence number it names belongs to the stream it came from. A full
	// peer does not consume the stream at all.
	seq := hello.AppliedSeq
	if hello.NeedsSnapshot || hello.Mode == ModeFull {
		seq = 0
	}
	sess.src.setAck(sess, epoch, seq)
	return nil
}

// readLoop reads the messages of the peer.
func (sess *sourceSession) readLoop(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		t, payload, err := sess.conn.readFrame()
		if err != nil {
			if errors.Is(err, ErrInvalidFrame) {
				sess.sendError(CodeProtocol, "the frame is not a frame of the protocol")
			}
			return err
		}
		switch t {
		case MsgAck:
			m, err := decodeAck(payload)
			if err != nil {
				sess.sendError(CodeProtocol, "the acknowledgement is malformed")
				return err
			}
			sess.onAck(m)
		case MsgFlowControl:
			m, err := decodeFlowControl(payload)
			if err != nil {
				sess.sendError(CodeProtocol, "the flow control message is malformed")
				return err
			}
			sess.onFlowControl(m)
		case MsgPause:
			m, err := decodePause(payload)
			if err != nil {
				sess.sendError(CodeProtocol, "the pause is malformed")
				return err
			}
			sess.onPause(m)
		case MsgResume:
			m, err := decodeResume(payload)
			if err != nil {
				sess.sendError(CodeProtocol, "the resume is malformed")
				return err
			}
			sess.onResume(m)
		case MsgHeartbeat:
			if _, err := decodeHeartbeat(payload); err != nil {
				sess.sendError(CodeProtocol, "the heartbeat is malformed")
				return err
			}
			// The heartbeat is not answered. Both sides send their own,
			// an answer would only bounce between them.
		case MsgError:
			m, _ := decodeError(payload)
			return fmt.Errorf("protocol: the peer sent an error: %s", m.Message)
		case MsgResyncRequired:
			m, _ := decodeResyncRequired(payload)
			return fmt.Errorf("%w: the peer asks for a new snapshot: %s", ErrResyncRequired, m.Reason)
		default:
			sess.sendError(CodeProtocol, fmt.Sprintf("the message %s is not expected", t))
			return fmt.Errorf("%w: the message %s is not expected", ErrInvalidFrame, t)
		}
	}
}

// sendLoop pushes the segments of the source.
func (sess *sourceSession) sendLoop(ctx context.Context) error {
	// The queue holds the segments that were fetched and that were not
	// sent yet. They are fetched once and not once per batch.
	var queue []Segment
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The stream of the source was reset: the segments of the old stream
		// are gone and the sequence numbers of the new stream start over.
		// The peer has to ask for a new baseline, the session ends.
		if epoch := sess.src.src.Epoch(); epoch != sess.epoch {
			sess.mu.Lock()
			sent := sess.sent
			sess.mu.Unlock()
			sess.sendResync(ResyncEpochMismatch, epoch, sent)
			return fmt.Errorf("%w: the stream of the source is at the epoch %d, the session is at %d", ErrResyncRequired, epoch, sess.epoch)
		}
		sess.mu.Lock()
		paused := sess.paused
		pausedAck := sess.pausedAck
		limit := sess.limit
		unacked := sess.unacked
		sent := sess.sent
		fetched := sess.fetched
		reset := sess.resetQueue
		mode := sess.mode
		sess.mu.Unlock()

		if paused {
			// The answer is sent here and not in the read loop: the send
			// loop is the only party that knows that no batch follows it.
			if !pausedAck {
				sess.mu.Lock()
				last := sess.lastSent
				sess.pausedAck = true
				sess.mu.Unlock()
				if err := sess.conn.writeMessage(Paused{LastSentSeq: last}); err != nil {
					return err
				}
			}
			if err := sess.wait(ctx, pollInterval); err != nil {
				return err
			}
			continue
		}
		if reset {
			// The peer asked the source to continue after a sequence
			// number, the segments that were fetched are fetched again.
			sess.mu.Lock()
			sess.resetQueue = false
			sess.mu.Unlock()
			queue = nil
			fetched = sent
		}
		if mode == ModeFull {
			// A full peer does not consume the increments of the stream: the
			// session waits for the peer to end it.
			if err := sess.wait(ctx, pollInterval); err != nil {
				return err
			}
			continue
		}

		// The batch never holds more than the window of the peer
		// allows, so that the bytes in flight stay below the limit.
		budget := sess.src.cfg.MaxBatchBytes
		if room := limit - unacked; room < budget {
			budget = room
		}
		if budget <= 0 {
			if err := sess.wait(ctx, pollInterval); err != nil {
				return err
			}
			continue
		}
		if len(queue) == 0 {
			segs, err := sess.src.src.SegmentsAfter(ctx, fetched, budget)
			if err != nil {
				return err
			}
			if len(segs) == 0 {
				if err := sess.wait(ctx, pollInterval); err != nil {
					return err
				}
				continue
			}
			queue = segs
			sess.mu.Lock()
			sess.fetched = segs[len(segs)-1].SeqEnd
			sess.mu.Unlock()
		}
		chosen, batch, err := packBatch(queue, budget, sess.src.cfg.MaxFrameBytes)
		if err != nil {
			return err
		}
		if err := sess.conn.writeMessage(batch); err != nil {
			return err
		}
		sess.advance(sent, chosen)
		queue = queue[len(chosen):]
	}
}

// needsSnapshotLocked reports whether the peer asked for a snapshot.
func (sess *sourceSession) needsSnapshotLocked() bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.needsSnapshot
}

// modeLocked returns the mode the peer joined in.
func (sess *sourceSession) modeLocked() Mode {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.mode
}

// advance records the segments that were sent.
//
// The cursor only moves when it did not move while the batch was written: a
// resume that arrived in the meantime names the sequence number the source
// continues after and it wins.
func (sess *sourceSession) advance(cursor uint64, chosen []Segment) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	moved := sess.sent != cursor
	for _, seg := range chosen {
		if !moved {
			sess.sent = seg.SeqEnd
		}
		sess.lastSent = seg.SeqEnd
		sess.pending = append(sess.pending, inflight{seqEnd: seg.SeqEnd, bytes: int64(len(seg.Bytes))})
		sess.unacked += int64(len(seg.Bytes))
	}
}

// heartbeatLoop keeps the connection alive.
func (sess *sourceSession) heartbeatLoop(ctx context.Context) error {
	ticker := time.NewTicker(sess.src.cfg.HeartbeatInterval)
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
		}
	}
}

// onAck records the sequence number the peer applied.
func (sess *sourceSession) onAck(m Ack) {
	if m.Epoch != sess.epoch {
		// The peer is part of another generation of the stream, the
		// sequence numbers of the two do not mean the same thing.
		sess.sendResync(ResyncEpochMismatch, m.Epoch, m.AppliedSeq)
		return
	}
	sess.mu.Lock()
	if m.AppliedSeq > sess.applied {
		sess.applied = m.AppliedSeq
	}
	sess.pending, sess.unacked = dropAcked(sess.pending, sess.unacked, sess.applied)
	applied := sess.applied
	sess.mu.Unlock()
	sess.src.setAck(sess, sess.epoch, applied)
	sess.wakeup()
}

// onFlowControl records the limit of the bytes in flight.
//
// The limit is clamped, a peer that names a limit that does not fit into an
// int does not open the window of the source.
func (sess *sourceSession) onFlowControl(m FlowControl) {
	limit := int64(m.MaxUnackedBytes)
	if limit < 0 || limit > math.MaxInt32 {
		limit = math.MaxInt32
	}
	sess.mu.Lock()
	sess.limit = limit
	sess.mu.Unlock()
	sess.wakeup()
}

// onPause stops the push of segments.
//
// The answer is not sent here: the send loop is the only party that knows
// that no batch follows the answer.
func (sess *sourceSession) onPause(m Pause) {
	sess.mu.Lock()
	sess.paused = true
	sess.pausedAck = false
	sess.pending, sess.unacked = dropAcked(sess.pending, sess.unacked, m.AppliedSeq)
	sess.mu.Unlock()
	sess.wakeup()
}

// onResume starts the push of segments again.
func (sess *sourceSession) onResume(m Resume) {
	sess.mu.Lock()
	sess.paused = false
	sess.pausedAck = false
	sess.sent = m.AppliedSeq
	sess.fetched = m.AppliedSeq
	sess.resetQueue = true
	sess.pending, sess.unacked = dropAcked(sess.pending, sess.unacked, m.AppliedSeq)
	sess.mu.Unlock()
	sess.wakeup()
}

// dropAcked returns the segments that were not acknowledged yet and the
// number of bytes that are in flight.
func dropAcked(list []inflight, unacked int64, applied uint64) ([]inflight, int64) {
	keep := list[:0]
	for _, p := range list {
		if p.seqEnd <= applied {
			unacked -= p.bytes
			continue
		}
		keep = append(keep, p)
	}
	return keep, unacked
}

// wakeup tells the send loop that the state of the session changed.
func (sess *sourceSession) wakeup() {
	select {
	case sess.wake <- struct{}{}:
	default:
	}
}

// wait waits for the state of the session to change or for the timeout.
func (sess *sourceSession) wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-sess.done:
		return sess.errLocked()
	case <-sess.wake:
		return nil
	case <-timer.C:
		return nil
	}
}

// sendError tells the peer that the connection is ended.
func (sess *sourceSession) sendError(code ErrorCode, msg string) {
	_ = sess.conn.writeMessage(Error{Code: code, Message: msg})
}

// sendResync tells the peer that a new snapshot is needed.
func (sess *sourceSession) sendResync(reason ResyncReason, epoch, seq uint64) {
	sess.src.noteResync()
	_ = sess.conn.writeMessage(ResyncRequired{Reason: reason, Epoch: epoch, Seq: seq})
}

// packBatch packs the segments into a batch.
//
// A batch holds at most MaxSegmentsPerBatch segments and its payload holds
// at most maxBatch bytes. A segment that does not fit into a batch is sent
// in a batch of its own. A segment that does not fit into a frame is an
// error, it is neither cut nor split.
func packBatch(segs []Segment, maxBatch, maxFrame int64) ([]Segment, Batch, error) {
	var chosen []Segment
	var raw [][]byte
	size := int64(0)
	for _, seg := range segs {
		if len(seg.Bytes) == 0 {
			return nil, Batch{}, fmt.Errorf("protocol: the segment %d holds no bytes", seg.SeqStart)
		}
		n := int64(4 + len(seg.Bytes))
		if n > maxFrame {
			return nil, Batch{}, fmt.Errorf("protocol: the segment %d holds %d bytes, a frame holds %d bytes", seg.SeqStart, len(seg.Bytes), maxFrame)
		}
		if len(chosen) > 0 && (len(chosen) >= MaxSegmentsPerBatch || size+n > maxBatch) {
			break
		}
		chosen = append(chosen, seg)
		raw = append(raw, seg.Bytes)
		size += n
	}
	return chosen, Batch{Segments: raw}, nil
}
