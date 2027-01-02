package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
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
	// protectionTimeout bounds the protection of the primary database.
	protectionTimeout = 10 * time.Second
	// protectionCooldown is the time the runtime waits before it lets a peer
	// probe the stream again.
	protectionCooldown = 30 * time.Second
	// protectionProbeTimeout is the time a probe has to make progress.
	protectionProbeTimeout = 30 * time.Second
	// diskMarginShare is the share of the volume of the primary database that
	// has to be free besides the budget of the write-ahead log.
	diskMarginShare = 20
	// protectionRecoverDivisor divides the budget of the write-ahead log:
	// the live frames have to fall below that share of it before a peer may
	// probe the stream again.
	protectionRecoverDivisor = 2
)

// errProbeTaken reports that the peer may not take a baseline.
//
// The probe of the stream is on the line: one peer holds it and it proves
// that the relay works again.
var errProbeTaken = errors.New("source: the probe of the stream is on the line")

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
	// probeAt is the time the probe was granted.
	probeAt time.Time
	// probePeer is the name of the peer that took the new baseline.
	probePeer string
	// probeUntil is the time the probe has to make progress.
	probeUntil time.Time
	// probeAnchoredAt is the time the anchor of the probe was taken.
	probeAnchoredAt time.Time
	// probeTargetSeq is the sequence number the stream had when the anchor of
	// the probe was taken. The peer has to apply the increments that follow
	// the baseline and the target does not move while it catches up.
	probeTargetSeq uint64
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
		case <-p.wake:
			// The spool is full: the pressure of the primary database is
			// checked at once.
		}
		p.closeDisabledPeers()
		p.guardPrimary(ctx)
		p.isolateTheStuckPeers(ctx)
	}
}

// wakeWatchdog tells the watchdog that the spool is full.
//
// The channel holds one signal: a watchdog that is busy does not need to
// know twice that the spool is full.
func (p *Peer) wakeWatchdog() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// isolateTheStuckPeers isolates the peers that do not make progress.
//
// The isolation waits for the spool and for the collection of the segments:
// it runs on a goroutine of its own and the watchdog of the primary database
// does not wait for it. The primary database may not wait for a collection
// that is stuck.
func (p *Peer) isolateTheStuckPeers(ctx context.Context) {
	p.isolateMu.Lock()
	if p.isolating {
		// The isolation of the last round is still running: it waits for the
		// spool and the watchdog does not wait for it.
		p.isolateMu.Unlock()
		return
	}
	p.isolating = true
	p.isolateMu.Unlock()

	go func() {
		defer func() {
			p.isolateMu.Lock()
			p.isolating = false
			p.isolateMu.Unlock()
		}()
		p.noteProgress()
		p.checkSnapshotSessions()
		// The isolation is bounded: the watchdog may not wait for the spool or
		// for the network.
		rctx, cancel := context.WithTimeout(ctx, protectionRetryTimeout)
		defer cancel()
		p.isolateStuckPeers(rctx)
	}()
}

// checkSnapshotSessions ends the downloads that may not continue.
//
// A session that transfers a snapshot may not continue when the stream of the
// segments moved on or when the segments the peer needs are gone. The peer
// takes a new baseline then: the download that is of no use is ended at once.
func (p *Peer) checkSnapshotSessions() {
	epoch := p.sp.Epoch()
	oldest, haveOldest := p.oldestSeq()
	sessions := p.proto.SnapshotSessions()
	stale := map[string]string{}
	for _, sess := range sessions {
		if sess.Mode == protocol.ModeFull || !sess.Transferring {
			// A peer of the full mode takes a copy of the primary database:
			// the copy holds every increment on its own and the stream of the
			// segments is of no use to it. A transfer without a session on
			// the line has no connection to end.
			continue
		}
		switch {
		case sess.Epoch != epoch:
			// The stream of the segments moved on: the baseline of the
			// download belongs to a stream that is gone.
			stale[sess.PeerID] = "the stream of the segments moved on"
		case haveOldest && oldest > sess.BaselineSeq+1:
			// The segments the peer needs are gone: the download ends in a
			// gap that the peer cannot close.
			stale[sess.PeerID] = "the segments of the stream are gone"
		}
	}
	for _, sess := range sessions {
		if !sess.Transferring {
			continue
		}
		reason, ok := stale[sess.PeerID]
		if !ok {
			continue
		}
		// Every lane of the peer is ended: the download is of no use.
		p.proto.CloseSession(sess.ID, reason)
	}
}

// oldestSeq returns the lowest sequence number the spool can still provide.
//
// A spool that holds no segment was collected: the increments it held are
// gone. The lowest sequence number it can still provide is the one that
// follows the last transaction it holds. A spool that cannot be read reports
// false: the gap of the snapshot sessions is not judged in the round.
func (p *Peer) oldestSeq() (uint64, bool) {
	seq, err := p.spoolSrc.OldestSeq()
	if err != nil {
		return 0, false
	}
	return seq, true
}

// guardPrimary protects the primary database when the relay cannot keep up.
//
// The write-ahead log of the primary database has a budget: the driver gives
// the space of the log back when no consumer holds the frames of the log. The
// capture stands still when the spool is full and the frames of the log stay
// in the log: the log grows until the runtime protects the database.
//
// The protection is entered when the log is at its budget and the capture
// stands still: the frames of the log that wait for the capture fill the
// budget of the log and they do not shrink. A log that is at its budget for a
// moment is not enough: a big transaction and a reader that holds the log are
// not the fault of the relay.
//
// The judgement does not wait for the spool: the collection of the segments
// may hold the lock of the spool for a long time and the primary database may
// not wait for it.
func (p *Peer) guardPrimary(ctx context.Context) {
	if p.isProtected() {
		p.recoverProtection(ctx)
		return
	}
	st := p.drv.Stats()
	budget := p.drv.WALMaxBytes()
	if budget <= 0 || !p.drv.Capturing() {
		// The relay does not hold the frames of the log: the driver writes
		// them back on its own. The rounds that follow start over.
		p.resetStall()
		return
	}
	if st.WALLiveBytes < budget {
		// The log is below its budget: the business is not blocked yet. The
		// rounds that follow start over: the protection needs two rounds at
		// the budget.
		p.resetStall()
		return
	}
	if p.captureSuspended() {
		// The capture stands still on purpose: the snapshot of a peer or the
		// operator holds it. The frames of the log that wait for the capture
		// grow and the runtime does not protect the primary database then.
		p.resetStall()
		return
	}
	if !p.noteStall(st.WALUnackedBytes, p.backlogBytes(), budget) {
		// The capture moves: the log was at its budget for a moment.
		return
	}

	// The log is at its budget and the capture stands still. The protection
	// stops the relay: it closes the admission and the capture at once and
	// it does not wait for the spool. The cleanup of the stream of the
	// segments follows and it may wait.
	//
	// The volume of the primary database is too full: the protection follows
	// at once. The log may grow to its budget while the capture stands still
	// and the volume has to hold that space.
	reason := fmt.Sprintf("the write-ahead log holds %d bytes, the limit is %d bytes and the capture stands still",
		st.WALLiveBytes, budget)
	if p.diskMarginLow() {
		reason = fmt.Sprintf("the write-ahead log holds %d bytes, the limit is %d bytes, the capture stands still and the volume of the primary database is full",
			st.WALLiveBytes, budget)
	}
	pctx, cancel := context.WithTimeout(ctx, protectionTimeout)
	defer cancel()
	p.protect(pctx, reason)
}

// resetStall forgets the rounds the capture stood still.
//
// The log is below its budget: the rounds that follow start over.
func (p *Peer) resetStall() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stalled = 0
}

// noteStall remembers the state of the capture and reports whether the
// capture stands still.
//
// The frames of the log that wait for the capture are the frames it did not
// acknowledge. They fill the budget of the log when the capture does not keep
// up with the business: the capture frees less space than the business takes
// and the log grows with them.
//
// A capture that frees a little space in every round does not keep up with a
// business that writes faster: the frames that wait for it grow and the log
// grows all the same.
//
// A reader of the primary database that holds the log open does not hold the
// capture back: the capture takes the frames of the log away and the frames
// that wait for it shrink.
//
// The backlog of the round is the number of the frames that waited for the
// capture when it started: the capture takes them away in every round of a
// capture that keeps up and the number does not grow.
func (p *Peer) noteStall(unacked, backlog int64, budget int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	behind := unacked >= budget && backlog >= p.lastBacklog
	if behind {
		p.stalled++
	} else {
		p.stalled = 0
	}
	p.lastBacklog = backlog
	return p.stalled >= protectionStallRounds
}

// diskMarginLow reports that the volume of the primary database is too full.
//
// The log of the primary database may grow to its budget while the capture
// stands still: the volume has to hold that space and a share of its own.
//
// The volume of the spool and the volume of the snapshots are judged on their
// own: the space that is left on the volume of the spool says nothing about
// the space that is left on the volume of the primary database.
func (p *Peer) diskMarginLow() bool {
	st := p.drv.Stats()
	if st.DiskTotalBytes == 0 {
		// The state of the volume is unknown: the runtime does not guess.
		return false
	}
	margin := uint64(p.drv.WALMaxBytes()) + st.DiskTotalBytes/diskMarginShare
	return st.DiskFreeBytes < margin
}

// protect gives the primary database back to SQLite and stops the relay.
//
// The order of the steps is fixed:
//
//  1. the admission is closed: the peers that connect are refused and no
//     baseline is produced.
//  2. the sessions that run are cancelled: a write that blocks does not hold
//     the protection up.
//  3. the capture is closed: the driver has no consumer and SQLite writes the
//     frames of the log back on its own.
//  4. the capture stands still: no increment enters the spool while the
//     stream of the segments is given up.
//  5. the marker is removed: the stream of the segments may not be continued.
//  6. the spool is reset: the epoch is raised once and the segments are gone.
//  7. the leftovers are dropped.
//
// The steps that release the primary database do not wait for the spool: the
// cleanup of the stream of the segments follows them and it may wait for the
// collection of the segments.
//
// The protection does not write the log back: the business does not stand
// still while the log is written back. The driver writes the frames of the log
// back on its own once it has no consumer.
func (p *Peer) protect(ctx context.Context, reason string) {
	p.beginProtection(reason)
	p.giveUpTheStream(ctx, reason)
}

// stopTheRelay stops the relay to the peers.
//
// The sessions that run are cancelled and the capture is closed: the driver
// has no consumer and SQLite writes the frames of the log back into the
// database file.
//
// The steps do not wait for the spool: the primary database is out of the
// danger before the cleanup of the stream of the segments begins.
func (p *Peer) stopTheRelay(reason string) {
	p.proto.CloseSessions(reason)
	p.drv.StopCapture()
}

// giveUpTheStream gives the stream of the segments up.
//
// The lock of the abandon keeps the stream given up once: the pause of the
// operator and the collection do not break it at the same time. The lock is
// taken with a deadline: the watchdog may not wait for a reclaim that writes
// the whole log back.
//
// The capture stands still while the stream is given up: no increment enters
// the spool.
//
// It reports whether the stream of the segments is gone.
func (p *Peer) giveUpTheStream(ctx context.Context, reason string) bool {
	// The relay stops at once: the sessions that run are cancelled and the
	// capture is closed. The driver has no consumer and SQLite writes the
	// frames of the log back into the database file.
	//
	// The steps do not wait for the spool: the primary database is out of the
	// danger before the cleanup of the stream of the segments begins.
	p.stopTheRelay(reason)

	// The capture stands still: no increment enters the spool while the
	// stream of the segments is given up.
	resume, err := p.Suspend(ctx)
	if err != nil {
		p.failOperation(sourceCapture, err)
		return false
	}
	defer resume()

	// The stream of the segments is gone: the marker is removed before the
	// spool is reset, so that a runtime that crashes in between finds a
	// stream that it may not continue.
	if !p.lockAbandon(ctx) {
		p.failOperation(sourceCapture, ctx.Err())
		return false
	}
	defer p.abandonMu.Unlock()

	reset := p.resetForProtection(ctx)
	if !reset {
		// The stream of the segments is not gone: the transactions that did
		// not fit into the spool wait for it and they are not lost.
		return false
	}

	// The transactions that did not fit into the spool belong to the stream
	// that is gone.
	p.dropPending()
	// The files of the snapshots are gone: the peers take a new baseline.
	p.prod.Release()
	return true
}

// lockAbandon takes the lock of the abandon.
//
// The lock is taken with a deadline: the watchdog may not wait for a reclaim
// that writes the whole log back.
func (p *Peer) lockAbandon(ctx context.Context) bool {
	for {
		if p.abandonMu.TryLock() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(10 * time.Millisecond):
		}
	}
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
	p.protection.probeAt = time.Time{}
	p.protection.probePeer = ""
	p.protection.probeUntil = time.Time{}
	p.protection.probeAnchoredAt = time.Time{}
	p.protection.probeTargetSeq = 0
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
		p.fail(sourceProtect, err)
	}
	if err := p.sp.Reset(ctx, p.resetTarget()); err != nil {
		// The stream of the segments is not gone: the protection holds and
		// the reset is tried again later.
		p.fail(sourceProtect, err)
		return false
	}
	p.clearResetTarget()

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
	// The stream of the segments is gone: the failure of the protection that
	// could not reset it is over.
	p.heal(sourceProtect)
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
		// The stream of the segments was not given up: it is given up again.
		// The protection holds until it succeeded.
		if time.Now().Before(st.cleanupAt) {
			return
		}
		// The cleanup is bounded: the watchdog may not wait for a collection
		// that writes the whole log back.
		cctx, cancel := context.WithTimeout(ctx, protectionTimeout)
		defer cancel()
		if !p.giveUpTheStream(cctx, st.reason) {
			p.protectMu.Lock()
			p.protection.cleanupAt = time.Now().Add(protectionCooldown)
			p.protectMu.Unlock()
		}
		return
	}
	if st.probePeer != "" {
		// A peer took the new baseline: it has to catch up with the stream of
		// the new generation.
		if p.probeSucceeded(st.probePeer) {
			p.liftProtection()
			return
		}
		if time.Now().After(st.probeUntil) {
			// The probe did not make progress: the protection holds and the
			// cooldown starts over.
			peer := st.probePeer
			p.protectMu.Lock()
			p.protection.probePeer = ""
			p.protection.probeUntil = time.Time{}
			p.protection.probeAnchoredAt = time.Time{}
			p.protection.probeTargetSeq = 0
			p.protection.nextProbeAt = time.Now().Add(protectionCooldown)
			p.protectMu.Unlock()
			// The session of the peer ends: it may not work on the epoch
			// whose capture was closed.
			p.proto.ClosePeer(peer, "the probe did not make progress")
			// The anchor of the probe is given up: the next peer takes a new
			// baseline and the stream does not continue from a gap.
			p.prod.Release()
			// The transactions that did not fit into the spool belong to the
			// stream that is gone.
			p.dropPending()
			// The anchor of the probe opened the capture: the runtime closes
			// it again. The peers wait for the next probe.
			p.drv.StopCapture()
		}
		return
	}
	if st.probeGranted {
		// A peer may connect to probe the stream. The probe is given up when
		// no peer takes a new baseline in time.
		if time.Now().After(st.probeAt.Add(protectionProbeTimeout)) {
			p.protectMu.Lock()
			p.protection.probeGranted = false
			p.protection.nextProbeAt = time.Now().Add(protectionCooldown)
			p.protectMu.Unlock()
		}
		return
	}
	if time.Now().Before(st.nextProbeAt) {
		return
	}
	if p.logPressure() >= p.recoveryLevel() {
		// The log still holds the frames that are not written back: the
		// protection holds.
		return
	}
	// One peer may probe the stream.
	p.protectMu.Lock()
	p.protection.probeGranted = true
	p.protection.probeAt = time.Now()
	p.protection.probeUntil = time.Now().Add(protectionProbeTimeout)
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
	p.protection.probeTargetSeq = 0
	p.protection.nextProbeAt = time.Time{}
	p.protection.recoveredAt = time.Now()
	// The protection is over: the failure of the protection is over.
	p.heal(sourceProtect)
}

// recoveryLevel returns the number of bytes the frames that the write-ahead
// log holds have to fall below before a peer may probe the stream.
func (p *Peer) recoveryLevel() int64 {
	budget := p.drv.WALMaxBytes()
	if budget <= 0 {
		return 0
	}
	return budget / protectionRecoverDivisor
}

// logPressure returns the number of bytes the write-ahead log holds that
// SQLite has not written back into the database file.
//
// The frames of the generation that is alive are the high water mark of the
// log: they stay in the file when they are written back and the file does not
// shrink. The space the log takes is the space of the frames that are not
// written back: SQLite reuses it when the next write starts a new generation
// of the log.
func (p *Peer) logPressure() int64 {
	st := p.drv.Stats()
	if st.BackfillFrames < 0 || st.WALFrames < 0 || st.PageSize <= 0 {
		// SQLite could not report the state of the log: the pressure is
		// unknown and the protection holds.
		return p.drv.WALMaxBytes()
	}
	if st.WALFrames <= st.BackfillFrames {
		return 0
	}
	return int64(st.WALFrames-st.BackfillFrames) * int64(st.PageSize)
}

// probeSucceeded reports whether the peer that probes the stream caught up.
//
// The peer acknowledges the stream of the new generation after it installed
// the baseline. The acknowledgement is the proof that the relay works again.
//
// The peer has to apply the increments that follow the baseline: the
// acknowledgement of the baseline alone says that the snapshot arrived. The
// target of the probe is the sequence number the stream had when the anchor
// was taken: the target does not move and the peer may catch up with it.
//
// The peer has to be on the line as well: the acknowledgement of a peer that
// went away says nothing about the relay.
func (p *Peer) probeSucceeded(peerID string) bool {
	if peerID == "" || p.isDisabled(peerID) {
		return false
	}
	p.protectMu.Lock()
	anchoredAt := p.protection.probeAnchoredAt
	target := p.protection.probeTargetSeq
	p.protectMu.Unlock()
	if anchoredAt.IsZero() {
		// The anchor of the probe was not taken yet: the peer holds no
		// baseline.
		return false
	}
	if !slices.Contains(p.proto.ConnectedPeers(), peerID) {
		// The peer went away: its acknowledgement says nothing about the
		// relay.
		return false
	}
	epoch := p.sp.Epoch()
	var applied uint64
	for _, ack := range p.proto.PeerAcks() {
		if ack.ID != peerID {
			continue
		}
		if ack.Epoch != epoch {
			return false
		}
		if !ack.UpdatedAt.After(anchoredAt) {
			// The acknowledgement comes from before the anchor: the peer
			// holds no baseline.
			return false
		}
		applied = ack.Seq
	}
	if applied <= target {
		// The peer installed the baseline and it did not apply an increment
		// of the new generation yet: the relay to the peers is not proven.
		return false
	}
	// The log of the primary database is out of the danger: the probe may
	// lift the protection.
	return p.logPressure() < p.recoveryLevel()
}

// claimProbe takes the probe of the stream for the peer.
//
// The probe is claimed when the peer asks for a baseline: the claim is
// atomic and one peer holds it. The peer that holds it proves that the relay
// works again.
//
// The claim is given back when the snapshot fails: the next peer may probe the
// stream then.
func (p *Peer) claimProbe(peerID string) bool {
	if p.isDisabled(peerID) {
		return false
	}
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if !p.protection.active {
		return true
	}
	if !p.protection.probeGranted || p.protection.probePeer != "" {
		// The probe is on the line or it was not granted: no other peer may
		// take a baseline.
		return false
	}
	p.protection.probePeer = peerID
	p.protection.probeUntil = time.Now().Add(protectionProbeTimeout)
	p.protection.probeAnchoredAt = time.Time{}
	p.protection.probeTargetSeq = 0
	// The probe is on the line: the admission closes again.
	p.protection.probeGranted = false
	return true
}

// releaseProbe gives the probe of the stream back.
//
// The peer that held the probe did not take the baseline: the next peer may
// probe the stream.
func (p *Peer) releaseProbe(peerID string) {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if p.protection.probePeer != peerID {
		return
	}
	p.protection.probePeer = ""
	p.protection.probeUntil = time.Time{}
	p.protection.probeAnchoredAt = time.Time{}
	p.protection.probeGranted = true
}

// isProbePeer reports whether the peer holds the probe of the stream.
func (p *Peer) isProbePeer(peerID string) bool {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	return p.protection.probePeer == peerID
}

// noteProbeAnchor remembers that the peer took the new baseline.
//
// The peer that probes the stream acknowledges the stream of the new
// generation after it installed the baseline: the acknowledgement that comes
// after the anchor is the proof that the relay works again.
//
// The target of the probe is the sequence number the stream had when the
// anchor was taken: the peer has to apply the increments that follow the
// baseline and the target does not move while it catches up.
func (p *Peer) noteProbeAnchor(peerID string) {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	if p.protection.probePeer != peerID {
		return
	}
	p.protection.probeAnchoredAt = time.Now()
	p.protection.probeTargetSeq = p.durableSeqOf()
}

// durableSeqOf returns the sequence number of the last transaction that is
// durable in the spool.
func (p *Peer) durableSeqOf() uint64 {
	ack, err := p.sp.Durable()
	if err != nil {
		p.fail(sourceProtect, err)
		return 0
	}
	return ack.Seq
}

// protectionState reports whether the runtime protects the primary database
// and whether a peer probes the stream.
//
// The two flags are read together: the protection may end between two reads.
func (p *Peer) protectionState() (protected, probing bool) {
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	return p.protection.active, p.protection.probeGranted || p.protection.probePeer != ""
}
