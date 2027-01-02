package source

import (
	"context"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// The isolation of the peers that do not make progress.
//
// A peer that does not apply the stream holds the threshold of the collection
// back: the segments it did not apply may not be collected and the spool grows
// until the whole relay has to be stopped. The runtime isolates such a peer:
// it takes the peer out of the threshold, it collects the segments and it
// ends the session of the peer. The peer comes back for a new baseline when
// its cooldown is over.
const (
	// isolateWindow is the time a peer has to make progress before it is
	// isolated.
	isolateWindow = 10 * time.Second
)

// isolateCooldowns are the times a peer has to wait before it may connect
// again. The time grows with the number of failures in a row.
var isolateCooldowns = []time.Duration{
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
	30 * time.Minute,
}

// peerState is the state of one peer that the runtime watches.
type peerState struct {
	// seq is the sequence number the peer applied the last time it was
	// looked at.
	seq uint64
	// at is the time the peer made progress the last time.
	at time.Time
	// transferred counts the bytes of a snapshot that are on the wire.
	transferred uint64
	// isolated reports that the runtime isolated the peer.
	isolated bool
	// cooldownUntil is the time the peer may connect again.
	cooldownUntil time.Time
	// streak is the number of times the peer was isolated in a row.
	streak int
}

// isolateStuckPeers isolates the peers that hold the threshold of the
// collection back and that do not make progress.
//
// The isolation comes before the protection of the primary database: a peer
// that does not make progress is taken out of the stream before the whole
// stream is given up.
func (p *Peer) isolateStuckPeers(ctx context.Context) {
	if !p.spoolUnderPressure() {
		return
	}
	acks, err := p.sp.PeerAcks()
	if err != nil {
		p.fail(sourcePeer, err)
		return
	}
	epoch := p.sp.Epoch()
	threshold := p.gcThreshold(epoch, acks)

	var stuck []string
	for _, a := range acks {
		if p.isDisabled(a.ID) {
			continue
		}
		if p.isReleased(a.ID) {
			continue
		}
		if p.effectiveBoundary(a.ID, effectiveSeq(a.Epoch, a.Seq, epoch)) != threshold {
			// The peer does not hold the threshold back: it is not the one
			// that stops the collection.
			continue
		}
		if !p.peerStuck(a.ID) {
			continue
		}
		stuck = append(stuck, a.ID)
	}
	for _, id := range stuck {
		p.isolatePeer(ctx, id)
	}
}

// spoolUnderPressure reports that the spool is bigger than it should be.
//
// The spool warns about the size it holds and it refuses the transactions
// that do not fit into it any more. A spool that refused a transaction is
// under pressure even when it is below the warning: the next transaction
// does not fit into it either.
func (p *Peer) spoolUnderPressure() bool {
	st := p.sp.Stats()
	if st.Warn {
		return true
	}
	return p.hasPending()
}

// peerStuck reports whether a peer did not make progress for the window of
// the isolation.
//
// The progress of a peer is the sequence number it applied: a heartbeat or a
// repeated acknowledgement is not progress. The bytes of a snapshot that are
// on the wire are progress as well: a download that moves is a peer that
// works.
func (p *Peer) peerStuck(peerID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.states[peerID]
	if !ok || st.at.IsZero() {
		// The peer is not known yet: the window of the isolation starts
		// when it is seen the first time.
		return false
	}
	return time.Since(st.at) > isolateWindow
}

// effectiveBoundary returns the sequence number the peer holds the collection
// back at.
//
// A peer that downloads a baseline holds the collection back at the baseline
// of its download: the segments below it are of no use to the peer, the
// baseline holds them. The collection and the isolation judge the peers by
// the same boundary.
func (p *Peer) effectiveBoundary(id string, seq uint64) uint64 {
	epoch := p.sp.Epoch()
	boundary := seq
	for _, sess := range p.proto.SnapshotSessions() {
		if sess.PeerID != id || sess.Mode == protocol.ModeFull {
			continue
		}
		if sess.Epoch != epoch {
			// The stream moved on: the baseline belongs to a stream that is
			// gone.
			continue
		}
		if sess.BaselineSeq > boundary {
			boundary = sess.BaselineSeq
		}
	}
	return boundary
}

// isolatePeer takes a peer out of the stream.
//
// The peer does not hold the threshold of the collection back any more: the
// segments it did not apply may be collected. The collection runs at once and
// the transactions that did not fit into the spool are written again.
//
// The session of the peer is ended afterwards: the peer may not continue from
// its baseline, the segments it needed are gone. The peer comes back for a
// new baseline when its cooldown is over.
func (p *Peer) isolatePeer(ctx context.Context, peerID string) {
	if p.isDisabled(peerID) {
		return
	}
	// The peer does not hold the threshold back any more.
	p.mu.Lock()
	st := p.state(peerID)
	p.released[peerID] = releasedPeer{seq: st.seq}
	st.isolated = true
	st.streak++
	st.cooldownUntil = time.Now().Add(isolateCooldown(st.streak))
	p.mu.Unlock()

	// The collection runs at once: the segments the peer did not apply are
	// gone.
	p.collectMu.Lock()
	err := p.collect(ctx)
	p.collectMu.Unlock()
	if err != nil {
		p.failOperation(sourceCollect, err)
	}

	// The transactions that did not fit into the spool are written again.
	if _, err := p.moveCapture(ctx); err != nil {
		p.failOperation(sourceCapture, err)
	}

	// The session of the peer ends: a write that blocks does not hold the
	// isolation up.
	//
	// The session that is closed is the one that was observed: a peer that
	// comes back in the meantime takes the place of the session it had.
	for _, id := range p.proto.SessionIDs(peerID) {
		p.proto.CloseSession(id, "the peer did not apply the stream")
	}
}

// isolateCooldown returns the time a peer has to wait before it may connect
// again.
//
// The time grows with the number of failures in a row: a peer that comes back
// and fails again waits longer.
func isolateCooldown(streak int) time.Duration {
	if streak < 1 {
		streak = 1
	}
	if streak > len(isolateCooldowns) {
		streak = len(isolateCooldowns)
	}
	return isolateCooldowns[streak-1]
}

// noteProgress remembers the progress of the peers.
//
// The progress of a peer is the sequence number it applied: a heartbeat or a
// repeated acknowledgement is not progress. A peer that caught up after it
// was isolated does not hold the failure count any more.
func (p *Peer) noteProgress() {
	// The collection removes the segments and remembers their bytes: the
	// read of the segments and the sample belong to the same moment.
	p.collectMu.Lock()
	defer p.collectMu.Unlock()
	epoch := p.sp.Epoch()
	acks := p.proto.PeerAcks()
	now := time.Now()
	segs, segErr := p.sp.Segments()

	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range acks {
		if a.Mode == protocol.ModeFull || p.disabledLocked(a.ID) {
			// A full peer does not consume the increments of the stream.
			continue
		}
		st := p.state(a.ID)
		seq := effectiveSeq(a.Epoch, a.Seq, epoch)
		if st.at.IsZero() {
			// The peer is new: the window of the isolation starts now.
			st.at = now
			st.seq = seq
			continue
		}
		if seq > st.seq {
			st.seq = seq
			st.at = now
			if st.isolated {
				// The peer caught up: the failure count is cleared.
				st.isolated = false
				st.streak = 0
				st.cooldownUntil = time.Time{}
			}
			continue
		}
		st.seq = seq
	}
	// The bytes of a snapshot that are on the wire are progress: a download
	// that stands still is a peer that does not make progress. The bytes of
	// the lanes of a peer are summed: one moving lane is progress.
	sums := map[string]uint64{}
	for _, sess := range p.proto.SnapshotSessions() {
		if sess.Mode == protocol.ModeFull || p.disabledLocked(sess.PeerID) {
			continue
		}
		sums[sess.PeerID] += sess.Transferred
	}
	for id, sum := range sums {
		st := p.state(id)
		if sum > st.transferred {
			st.transferred = sum
			st.at = now
		} else if sum < st.transferred {
			st.transferred = sum
		}
	}
	if segErr == nil {
		p.sampleIncrementsLocked(acks, epoch, segs, now)
	}
}

// state returns the state of the peer.
//
// The caller holds the lock of the runtime.
func (p *Peer) state(peerID string) *peerState {
	st, ok := p.states[peerID]
	if !ok {
		st = &peerState{}
		p.states[peerID] = st
	}
	return st
}

// noteIsolation adds the state of the isolation of the peer to its
// statistics.
func (p *Peer) noteIsolation(st *PeerStat) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.states[st.ID]
	if !ok {
		return
	}
	st.Isolated = s.isolated
	st.CooldownUntil = s.cooldownUntil
	st.CooldownStreak = s.streak
	st.LastProgressSeq = s.seq
	st.LastProgressAt = s.at
}

// inCooldown reports whether a peer has to wait before it may connect.
//
// The runtime refuses the peer while it waits: a peer that comes back right
// away does not get around its cooldown.
func (p *Peer) inCooldown(peerID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.states[peerID]
	if !ok || st.cooldownUntil.IsZero() {
		return false
	}
	return time.Now().Before(st.cooldownUntil)
}
