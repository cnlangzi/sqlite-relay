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
		p.setError(err)
		return err
	}
	// The transactions that did not fit into the spool belong to the stream
	// that is gone: they may not enter the new one.
	p.setPending(nil, nil)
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

// refuseWhenPaused wraps the hook of the caller.
//
// The peers that connect while the runtime is paused are refused: the reason
// of the refusal is part of the answer of the handshake.
func (p *Peer) refuseWhenPaused(hook func(context.Context, string, protocol.Mode) error) func(context.Context, string, protocol.Mode) error {
	return func(ctx context.Context, peerID string, mode protocol.Mode) error {
		if p.isPaused() {
			return errPeersPaused
		}
		if hook == nil {
			return nil
		}
		if err := hook(ctx, peerID, mode); err != nil {
			// The reason of the refusal of the hook stays on this side: the
			// peer is told that the source is not ready and the operator sees
			// the reason in the statistics of the runtime.
			p.setError(err)
			return errNotReady
		}
		return nil
	}
}

// afterAnchor settles the capture after the anchor of the chain.
//
// The anchor opens the capture of the driver: the runtime may not capture
// while it is paused. The check, the closing of the capture and the clearing
// of the flag happen under the lock of the pause. The lock of the pause comes
// before the lock of the runtime.
func (p *Peer) afterAnchor() error {
	p.pauseMu.Lock()
	defer p.pauseMu.Unlock()
	if p.paused {
		// The anchor opened the capture: the runtime closes it again and the
		// peers ask for a new anchor when the runtime is resumed.
		p.drv.StopCapture()
		return errPeersPaused
	}
	// The anchor is the baseline of the chain: the peers do not need a new
	// one.
	p.clearSnapshotRequired()
	return nil
}
