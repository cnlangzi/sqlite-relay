package source

import (
	"context"
	"errors"
	"fmt"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// errPeersPaused reports that the runtime refuses the peers.
//
// The reason of the refusal is visible to the peer: the operator sees in the
// status of the peer that the source is paused and not broken.
var errPeersPaused = errors.New("source: the peers are paused by the operator")

// errPeerIsolated reports that the runtime refuses a peer that it isolated.
//
// The peer does not apply the stream: it waits for its cooldown before it may
// come back.
var errPeerIsolated = errors.New("source: the peer is isolated and waits for its cooldown")

// errPeerDisabled reports that the operator disabled the peer.
var errPeerDisabled = errors.New("source: the peer is disabled by the operator")

// errNotReady reports that the runtime does not serve a peer.
//
// The reason of the refusal of the hook of the caller stays on this side: the
// peer is told that the source is not ready and the operator sees the reason
// in the statistics of the runtime.
var errNotReady = errors.New("source: the runtime is not ready")

// PausePeers stops the relay to every peer.
//
// The runtime refuses the peers that connect, it produces no baseline and it
// captures nothing: the primary database works as if it had no peer at all.
// The write-ahead log of the primary database is given back to SQLite on its
// own.
//
// The stream of the segments is broken: the epoch is raised, the segments are
// gone and the acknowledgements of the peers are of no use any more. The peers
// that are on the line get a resync and they come back for a new baseline when
// the runtime is resumed.
//
// A pause that could not break the stream holds: the peers stay refused and
// the error is reported. The stream of the segments is intact then and the
// peers that are on the line keep receiving it. The runtime stays paused
// until it is resumed.
//
// The pause does not survive a restart of the application: the runtime comes
// up without a baseline and the peers take one.
func (p *Peer) PausePeers(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("source: the pause was cancelled: %w", err)
	}
	if err := p.ctx.Err(); err != nil {
		return fmt.Errorf("source: the runtime is closed: %w", err)
	}
	// The operations of the operator do not interleave: the resume waits for
	// the pause that is in flight.
	p.pauseOpMu.Lock()
	defer p.pauseOpMu.Unlock()
	// The lock of the abandon keeps the collection from giving the stream up
	// while it is broken.
	p.abandonMu.Lock()
	defer p.abandonMu.Unlock()

	// The flag comes first: the peers that connect while the runtime is
	// paused are refused and no baseline is produced. The capture may not be
	// opened again while the pause holds.
	p.setPaused(true)

	// The capture stands still: no increment enters the spool while the
	// stream of the segments is reset.
	resume, err := p.Suspend(ctx)
	if err != nil {
		return err
	}
	defer resume()

	// The stream of the segments is gone: the epoch is raised, the segments
	// are gone and the capture is closed. The peers need a new baseline.
	if err := p.breakStreamLocked(ctx, errPeersPaused); err != nil {
		p.fail(sourcePeer, err)
		return err
	}
	// The transactions that did not fit into the spool belong to the stream
	// that is gone: they may not enter the new one.
	p.dropPending()
	// The pause worked: the failure of an earlier pause is over.
	p.heal(sourcePeer)
	return nil
}

// ResumePeers lets the peers connect again.
//
// The runtime refuses no peer any more. The capture stays closed until a peer
// that consumes the stream takes a new baseline: the stream of the segments
// has no anchor until then and the increments that follow the baseline are
// the ones the peers need.
func (p *Peer) ResumePeers(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("source: the resume was cancelled: %w", err)
	}
	if err := p.ctx.Err(); err != nil {
		return fmt.Errorf("source: the runtime is closed: %w", err)
	}
	// The operations of the operator do not interleave: the resume waits for
	// the pause that is in flight.
	p.pauseOpMu.Lock()
	defer p.pauseOpMu.Unlock()
	p.setPaused(false)
	// The resume worked: the failure of an earlier pause is over.
	p.heal(sourcePeer)
	return nil
}

// isPaused reports whether the runtime refuses the peers.
func (p *Peer) isPaused() bool {
	p.pauseMu.Lock()
	defer p.pauseMu.Unlock()
	return p.paused
}

// setPaused remembers whether the runtime refuses the peers.
func (p *Peer) setPaused(paused bool) {
	p.pauseMu.Lock()
	defer p.pauseMu.Unlock()
	p.paused = paused
}

// refuseWhenClosed wraps the hook of the caller.
//
// The peers that connect while the runtime is paused or while it protects the
// primary database are refused: the reason of the refusal is part of the
// answer of the handshake.
func (p *Peer) refuseWhenClosed(hook func(context.Context, string, protocol.Mode) error) func(context.Context, string, protocol.Mode) error {
	return func(ctx context.Context, peerID string, mode protocol.Mode) error {
		if err := p.admitPeer(peerID, mode); err != nil {
			return err
		}
		// The peer is admitted: the failure of a peer that was refused is
		// over.
		p.heal(sourcePeer)
		if hook == nil {
			return nil
		}
		if err := hook(ctx, peerID, mode); err != nil {
			// The reason of the refusal of the hook stays on this side: the
			// peer is told that the source is not ready and the operator sees
			// the reason in the statistics of the runtime.
			p.fail(sourcePeer, err)
			return errNotReady
		}
		return nil
	}
}

// admitPeer reports whether a peer may connect.
//
// The runtime refuses the peers while it is paused and while it protects the
// primary database. The protection grants one peer the chance to probe the
// stream: the peer takes a new baseline and the protection is lifted when it
// caught up.
//
// A peer that was isolated waits for its cooldown: it may not come back right
// away.
func (p *Peer) admitPeer(peerID string, mode protocol.Mode) error {
	if p.isDisabled(peerID) {
		return errPeerDisabled
	}
	if p.isPaused() {
		return errPeersPaused
	}
	if p.inCooldown(peerID) {
		// The peer waits for its cooldown: it may not come back right away.
		return errPeerIsolated
	}
	if p.isProtected() {
		if mode == protocol.ModeFull {
			// A peer of the full mode takes a copy of the primary database: it
			// proves nothing about the relay to the peers.
			return errProtected
		}
		if !p.probeAllowed(peerID) {
			return errProtected
		}
		return nil
	}
	return nil
}

// probeAllowed reports whether a peer may connect to probe the stream.
//
// The lanes of the peer that took the probe connect as well: the snapshot
// of the peer is served over all its lanes.
//
// The probe is not given up here: a peer that comes with an epoch that is
// gone is told to take a new baseline and it takes no baseline now. The peer
// that takes the baseline is the one that probes the stream.
func (p *Peer) probeAllowed(peerID string) bool {
	if p.isDisabled(peerID) {
		return false
	}
	p.protectMu.Lock()
	defer p.protectMu.Unlock()
	return p.protection.probeGranted || (peerID != "" && p.protection.probePeer == peerID)
}

// afterAnchor settles the capture after the anchor of the chain.
//
// The anchor opens the capture of the driver: the runtime may not capture
// while it is paused and it may not capture while it protects the primary
// database. The check, the closing of the capture and the clearing of the
// flag happen under the lock of the pause. The lock of the pause comes
// before the lock of the runtime.
//
// The peer that took the baseline is the one that probes the stream: the
// runtime remembers it.
func (p *Peer) afterAnchor(peerID string) error {
	p.pauseMu.Lock()
	defer p.pauseMu.Unlock()
	if p.paused {
		// The anchor opened the capture: the runtime closes it again and the
		// peers ask for a new anchor when the runtime is resumed.
		p.drv.StopCapture()
		return errPeersPaused
	}
	protected, probing := p.protectionState()
	if protected && (!probing || !p.isProbePeer(peerID)) {
		// The anchor opened the capture: the runtime closes it again. The
		// peers ask for a new anchor when the protection is lifted.
		//
		// The probe is on the line with one peer: the anchor of another peer
		// does not open the capture of the epoch that is stopped.
		p.drv.StopCapture()
		return errProtected
	}
	// The anchor of the probe proves that the relay works again.
	p.noteProbeAnchor(peerID)
	// The anchor is the baseline of the chain: the peers do not need a new
	// one.
	p.clearSnapshotRequired()
	return nil
}
