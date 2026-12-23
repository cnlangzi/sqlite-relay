package source

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// The watchdog that protects the primary database.
//
// The watchdog runs on a goroutine of its own: the check of the pressure of
// the primary database does not wait for the collection of the segments, for
// the spool or for the network. The business never waits for it either: the
// watchdog works on the state of the runtime and not on the write path of the
// primary database.
const (
	// protectionStallRounds is the number of checks the durable sequence
	// number of the spool has to stand still before the primary database is
	// protected.
	protectionStallRounds = 2
	// protectionRetryTimeout bounds the emergency reclaim.
	protectionRetryTimeout = 5 * time.Second
	// protectionCooldown is the time the runtime waits before it lets a peer
	// probe the stream again.
	protectionCooldown = 30 * time.Second
	// protectionProbeTimeout is the time a probe has to make progress.
	protectionProbeTimeout = 30 * time.Second
	// protectionRecoverDivisor divides the budget of the write-ahead log:
	// the live frames have to fall below that share of it before a peer may
	// probe the stream again.
	protectionRecoverDivisor = 2
)

// errProtected reports that the runtime protects the primary database.
//
// The peers are refused while the protection holds: the relay to the peers is
// stopped and the primary database works as if it had no peer.
var errProtected = errors.New("source: the runtime protects the primary database")

// protectionState is the state of the protection of the primary database.
//
// The protection holds when the relay cannot keep up: the admission is
// closed, the capture is closed and the peers have to take a new baseline.
type protectionState struct {
	// active reports that the protection holds.
	active bool
	// reason explains why the protection holds.
	reason string
	// since is the time the protection began.
	since time.Time
	// count is the number of protections the runtime entered.
	count uint64
	// cleaned reports that the stream of the segments was given up.
	cleaned bool
	// cleanupAt is the time the cleanup of the stream of the segments is
	// tried again.
	cleanupAt time.Time
	// nextProbeAt is the time the next probe may run.
	nextProbeAt time.Time
	// probeGranted reports that a peer may connect to probe the stream.
	probeGranted bool
	// probePeer is the name of the peer that probes the stream.
	probePeer string
	// probeUntil is the time the probe has to make progress.
	probeUntil time.Time
	// probeAnchoredAt is the time the anchor of the probe was taken.
	probeAnchoredAt time.Time
	// recoveredAt is the time the last protection was lifted.
	recoveredAt time.Time
}

// watchdogLoop watches the pressure of the primary database.
//
// The loop runs on its own: the check of the pressure does not wait for the
// collection of the segments, for the spool or for the network.
func (p *Peer) watchdogLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.ScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		p.watchdogRound(ctx)
	}
}

// watchdogRound isolates the peers that do not make progress and protects the
// primary database when the relay cannot keep up.
//
// The isolation comes first: a peer that does not make progress is taken out
// of the stream before the whole stream is given up.
func (p *Peer) watchdogRound(ctx context.Context) {
	p.noteProgress()
	p.checkSnapshotSessions()
	// The isolation is bounded: the watchdog may not wait for the spool or
	// for the network.
	rctx, cancel := context.WithTimeout(ctx, protectionRetryTimeout)
	defer cancel()
	p.isolateStuckPeers(rctx)
	p.guardPrimary(ctx)
}

// checkSnapshotSessions ends the downloads that may not continue.
//
// A session that transfers a snapshot may not continue when the stream of the
// segments moved on or when the segments the peer needs are gone. The peer
// takes a new baseline then: the download that is of no use is ended at once.
func (p *Peer) checkSnapshotSessions() {
	epoch := p.sp.Epoch()
	oldest := p.oldestSeq()
	for _, sess := range p.proto.SnapshotSessions() {
		switch {
		case sess.Epoch != epoch:
			// The stream of the segments moved on: the baseline of the
			// download belongs to a stream that is gone.
			p.proto.ClosePeer(sess.PeerID, "the stream of the segments moved on")
		case oldest > sess.BaselineSeq+1:
			// The segments the peer needs are gone: the download ends in a
			// gap that the peer cannot close.
			p.proto.ClosePeer(sess.PeerID, "the segments of the stream are gone")
		}
	}
}

// oldestSeq returns the lowest sequence number the spool can still provide.
//
// A spool that holds no segment was collected: the increments it held are
// gone. The lowest sequence number it can still provide is the one that
// follows the last transaction it holds.
func (p *Peer) oldestSeq() uint64 {
	refs, err := p.sp.Segments()
	if err != nil {
		return 0
	}
	if len(refs) == 0 {
		return p.spoolSeq() + 1
	}
	return refs[0].SeqStart
}

// guardPrimary protects the primary database when the relay cannot keep up.
//
// The write-ahead log of the primary database has a budget: the driver gives
// the space of the log back when no consumer holds the frames of the log. The
// capture stands still when the spool is full and the frames of the log stay
// in the log: the log grows until the runtime protects the database.
//
// The protection is entered when the log is at its budget and the capture
// stands still: the durable sequence number of the spool did not move for two
// checks in a row. A log that is at its budget for a moment is not enough: a
// big transaction and a reader that holds the log are not the fault of the
// relay.
func (p *Peer) guardPrimary(ctx context.Context) {
	if p.isProtected() {
		p.recoverProtection(ctx)
		return
	}
	st := p.drv.Stats()
	budget := p.drv.WALMaxBytes()
	if budget <= 0 || st.WALLiveBytes < budget || !p.drv.Capturing() {
		// The log is below its budget or the relay does not hold the frames
		// of the log: the driver writes them back on its own.
		p.noteDurable(p.spoolSeq())
		return
	}
	if !p.noteDurable(p.spoolSeq()) {
		// The capture moves: the log was at its budget for a moment.
		return
	}

	// The log is at its budget and the capture stands still. The emergency
	// reclaim gives the space of the spool back and writes the transactions
	// that did not fit into it once more.
	rctx, cancel := context.WithTimeout(ctx, protectionRetryTimeout)
	defer cancel()
	moved, err := p.emergencyReclaim(rctx)
	if err != nil {
		p.setError(err)
	}
	if moved {
		// The capture moves again: the space of the log is given back by
		// itself.
		return
	}
	p.protect(rctx, fmt.Sprintf("the write-ahead log holds %d bytes, the limit is %d bytes and the capture stands still",
		st.WALLiveBytes, budget))
}

// noteDurable remembers the durable sequence number of the spool.
//
// It reports whether the durable sequence number stood still for the number of
// checks the protection waits for.
func (p *Peer) noteDurable(seq uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastDurable == seq {
		p.stalled++
	} else {
		p.lastDurable = seq
		p.stalled = 0
	}
	return p.stalled >= protectionStallRounds
}

// spoolSeq returns the sequence number of the last transaction that is durable
// in the spool.
//
// A spool that cannot be read counts as empty: the runtime protects the
// primary database then.
func (p *Peer) spoolSeq() uint64 {
	ack, err := p.sp.Durable()
	if err != nil {
		p.setError(err)
		return 0
	}
	return ack.Seq
}

// emergencyReclaim writes the transactions that did not fit into the spool
// once more.
//
// The collection of the segments freed the room the transactions need: the
// collection runs in its own loop and the isolation of a peer that does not
// make progress collects the segments as well.
//
// It reports whether the capture moves: the transactions fit into the spool
// now and the space of the log is given back by itself.
func (p *Peer) emergencyReclaim(ctx context.Context) (bool, error) {
	return p.moveCapture(ctx)
}

// protect gives the primary database back to SQLite and stops the relay.
//
// The order of the steps is fixed:
//
//  1. the admission is closed: the peers that connect are refused and no
//     baseline is produced.
//  2. the sessions that run are cancelled: a write that blocks does not hold
//     the protection up.
//  3. the capture stands still: no increment enters the spool while the
//     stream of the segments is given up.
//  4. the marker is removed: the stream of the segments may not be continued.
//  5. the spool is reset: the epoch is raised once and the segments are gone.
//  6. the capture is closed: the driver has no consumer and SQLite writes the
//     frames of the log back on its own.
//  7. the leftovers are dropped.
//
// The protection does not write the log back: the business does not stand
// still while the log is written back. The driver writes the frames of the log
// back on its own once it has no consumer.
func (p *Peer) protect(ctx context.Context, reason string) {
	p.beginProtection(reason)

	// The sessions that run are cancelled: a write that blocks does not hold
	// the protection up.
	p.proto.CloseSessions(reason)

	// The capture stands still: no increment enters the spool while the
	// stream of the segments is given up.
	resume, err := p.Suspend(ctx)
	if err != nil {
		p.setError(err)
		return
	}
	defer resume()

	// The stream of the segments is gone: the marker is removed before the
	// spool is reset, so that a runtime that crashes in between finds a
	// stream that it may not continue.
	p.resetForProtection(ctx)

	// The capture is closed: the driver has no consumer and SQLite writes
	// the frames of the log back into the database file.
	p.drv.StopCapture()

	// The transactions that did not fit into the spool belong to the stream
	// that is gone.
	p.setPending(nil, nil)
	// The files of the snapshots are gone: the peers take a new baseline.
	p.prod.Release()
}

// beginProtection closes the admission and records the protection.
//
// The peers that connect are refused and no baseline is produced: the relay
// to the peers is stopped.
func (p *Peer) beginProtection(reason string) {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if p.protection.active {
		return
	}
	now := time.Now()
	p.protection.active = true
	p.protection.reason = reason
	p.protection.since = now
	p.protection.count++
	p.protection.cleaned = false
	p.protection.cleanupAt = time.Time{}
	p.protection.nextProbeAt = now.Add(protectionCooldown)
	p.protection.probeGranted = false
	p.protection.probePeer = ""
	p.protection.probeUntil = time.Time{}
	p.protection.probeAnchoredAt = time.Time{}
}

// isProtected reports whether the runtime protects the primary database.
func (p *Peer) isProtected() bool {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	return p.protection.active
}

// resetForProtection gives the stream of the segments up.
//
// The marker is removed before the spool is reset: the marker declares that
// the stream of the segments may not be continued. A runtime that crashes in
// between finds a stream that it may not continue and it asks the peers for a
// new baseline.
//
// The reset raises the epoch once: the segments of the stream that is gone
// and the acknowledgements of the peers belong to it.
func (p *Peer) resetForProtection(ctx context.Context) bool {
	// The marker describes a stream that is gone.
	if err := removeMarker(p.markerPath()); err != nil {
		p.setError(err)
	}
	if err := p.sp.Reset(ctx); err != nil {
		// The stream of the segments is not gone: the protection holds and
		// the reset is tried again later.
		p.setError(err)
		return false
	}

	p.mu.Lock()
	p.snapshotRequired = true
	p.snapshotReason = "the runtime protects the primary database"
	// The acknowledgements of the peers belong to the stream that is gone.
	p.threshold = 0
	p.ackSeq = map[string]uint64{}
	p.released = map[string]releasedPeer{}
	// The position the runtime continued from belongs to the stream that is
	// gone.
	p.resumeSet = false
	p.continuityChecked = false
	p.mu.Unlock()

	p.protectMu.Lock()
	p.protection.cleaned = true
	p.protectMu.Unlock()
	return true
}

// recoverProtection lifts the protection when the primary database is out of
// the danger.
//
// The runtime lets a peer probe the stream when the live frames of the log
// fell below the recovery level and the cooldown is over. The peer takes a
// new baseline: the protection is lifted when the peer caught up with the
// stream of the new generation.
func (p *Peer) recoverProtection(ctx context.Context) {
	p.protectMu.Lock()
	st := p.protection
	p.protectMu.Unlock()

	if !st.cleaned {
		// The stream of the segments was not given up: the reset is tried
		// again. The protection holds until it succeeded.
		if time.Now().Before(st.cleanupAt) {
			return
		}
		if !p.resetForProtection(ctx) {
			p.protectMu.Lock()
			p.protection.cleanupAt = time.Now().Add(protectionCooldown)
			p.protectMu.Unlock()
		}
		return
	}
	if st.probePeer != "" {
		// A peer probes the stream: it has to catch up with the stream of
		// the new generation.
		if p.probeSucceeded(st.probePeer) {
			p.liftProtection()
			return
		}
		if time.Now().After(st.probeUntil) {
			// The probe did not make progress: the protection holds and the
			// cooldown starts over.
			p.protectMu.Lock()
			p.protection.probePeer = ""
			p.protection.probeUntil = time.Time{}
			p.protection.probeAnchoredAt = time.Time{}
			p.protection.nextProbeAt = time.Now().Add(protectionCooldown)
			p.protectMu.Unlock()
			// The anchor of the probe opened the capture: the runtime closes
			// it again. The peers wait for the next probe.
			p.drv.StopCapture()
		}
		return
	}
	if st.probeGranted {
		// A peer may connect to probe the stream.
		return
	}
	if time.Now().Before(st.nextProbeAt) {
		return
	}
	if p.drv.Stats().WALLiveBytes >= p.recoveryLevel() {
		// The log is still at its budget: the protection holds.
		return
	}
	// One peer may probe the stream.
	p.protectMu.Lock()
	p.protection.probeGranted = true
	p.protectMu.Unlock()
}

// liftProtection ends the protection.
//
// The capture stays closed until a peer that consumes the stream takes a new
// baseline: the stream of the segments has no anchor until then.
func (p *Peer) liftProtection() {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if !p.protection.active {
		return
	}
	p.protection.active = false
	p.protection.reason = ""
	p.protection.cleaned = false
	p.protection.cleanupAt = time.Time{}
	p.protection.probeGranted = false
	p.protection.probePeer = ""
	p.protection.probeUntil = time.Time{}
	p.protection.probeAnchoredAt = time.Time{}
	p.protection.nextProbeAt = time.Time{}
	p.protection.recoveredAt = time.Now()
}

// recoveryLevel returns the number of bytes the live frames of the
// write-ahead log have to fall below before a peer may probe the stream.
func (p *Peer) recoveryLevel() int64 {
	budget := p.drv.WALMaxBytes()
	if budget <= 0 {
		return 0
	}
	return budget / protectionRecoverDivisor
}

// probeSucceeded reports whether the peer that probes the stream caught up.
//
// The peer acknowledges the stream of the new generation after it installed
// the baseline. The acknowledgement is the proof that the relay works again.
func (p *Peer) probeSucceeded(peerID string) bool {
	if peerID == "" {
		return false
	}
	p.protectMu.Lock()
	anchoredAt := p.protection.probeAnchoredAt
	p.protectMu.Unlock()
	if anchoredAt.IsZero() {
		// The anchor of the probe was not taken yet: the peer holds no
		// baseline.
		return false
	}
	epoch := p.sp.Epoch()
	for _, ack := range p.proto.PeerAcks() {
		if ack.ID != peerID {
			continue
		}
		if ack.Epoch != epoch {
			return false
		}
		return ack.UpdatedAt.After(anchoredAt)
	}
	return false
}

// noteProbeAnchor remembers that the anchor of the probe was taken.
//
// The peer that probes the stream acknowledges the stream of the new
// generation after it installed the baseline: the acknowledgement that comes
// after the anchor is the proof that the relay works again.
func (p *Peer) noteProbeAnchor() {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if p.protection.probePeer == "" {
		return
	}
	p.protection.probeAnchoredAt = time.Now()
}

// probeInFlight reports whether a peer probes the stream.
//
// The peer that probes the stream takes a new baseline: the runtime produces
// the snapshot for it and lets it open the capture again.
func (p *Peer) probeInFlight() bool {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	return p.protection.probePeer != ""
}
