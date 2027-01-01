package source

import (
	"context"
	"io"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// snapshotProvider serves the snapshots of the primary database.
//
// The mode of the peer travels in the context: a peer that consumes the
// stream takes the anchor of the chain, a peer that only wants a copy of the
// primary database takes a copy.
//
// The protocol tells the peer that the snapshot failed with a short message.
// The runtime keeps the reason of the failure: the operator sees it in the
// statistics of the runtime.
type snapshotProvider struct {
	p *Peer
}

// snapshotTransferring reports whether a snapshot of a peer is on the wire.
//
// The transfers that hold no session on the line keep the reader of their
// snapshot for the resume window: they do not hold the anchor of a new
// snapshot back.
func (p *Peer) snapshotTransferring() bool {
	for _, sess := range p.proto.SnapshotSessions() {
		if sess.Transferring {
			return true
		}
	}
	return false
}

// Snapshot writes a snapshot of the primary database.
//
// The anchor is the baseline of the chain: the capture continues after the
// boundary of the anchor and the increments that follow it enter the chain.
// The anchor opens the capture of the driver: the frames that were committed
// after the boundary stay in the log until the capture took them.
//
// A full peer does not consume the chain: it takes a copy of the primary
// database and it comes back for the next one. Its copy is not the baseline
// of the chain, the capture does not start for it and the chain of the peers
// does not need a new baseline.
//
// A paused runtime produces no anchor: the peer asks again when the runtime
// is resumed.
func (s *snapshotProvider) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	peerID := protocol.SnapshotPeer(ctx)
	// The operator disabled the peer: it gets no baseline.
	if s.p.isDisabled(peerID) {
		return protocol.SnapshotMeta{}, nil, errPeerDisabled
	}
	// The runtime is paused: it produces no anchor. The peer asks again
	// when the runtime is resumed.
	if s.p.isPaused() {
		return protocol.SnapshotMeta{}, nil, errPeersPaused
	}
	// The runtime protects the primary database: it produces no anchor. The
	// peer asks again when the protection is lifted.
	//
	// The peer that probes the stream takes a new baseline: the runtime
	// produces the snapshot for it.
	protected, probing := s.p.protectionState()
	if protected && !probing {
		return protocol.SnapshotMeta{}, nil, errProtected
	}
	// The transfers that hold no session on the line keep the reader of
	// the snapshot of the stream for the resume window: a new snapshot gets
	// a new anchor of the chain. A snapshot that is on the wire is shared.
	// A detached transfer keeps its own reader, not the anchor.
	if !s.p.snapshotTransferring() {
		s.p.prod.Release()
	}
	if protocol.SnapshotMode(ctx) == protocol.ModeFull {
		meta, r, err := s.p.prod.Copy(ctx)
		if err != nil {
			s.p.fail(sourceSnapshot, err)
			return meta, r, err
		}
		// The copy came out: the failure of an earlier snapshot is over.
		s.p.heal(sourceSnapshot)
		return meta, r, nil
	}
	// The peer claims the probe: one peer holds it and it proves that the
	// relay works again.
	if !s.p.claimProbe(peerID) {
		return protocol.SnapshotMeta{}, nil, errProbeTaken
	}
	meta, r, err := s.p.prod.Snapshot(ctx)
	if err != nil {
		// The snapshot did not come out: the probe is given back and the next
		// peer may take the baseline.
		s.p.releaseProbe(peerID)
		s.p.fail(sourceSnapshot, err)
		return meta, r, err
	}
	// The snapshot came out: the failure of an earlier snapshot is over.
	s.p.heal(sourceSnapshot)
	// The anchor opened the capture of the driver: the runtime may not
	// capture while it is paused.
	if err := s.p.afterAnchor(peerID); err != nil {
		_ = r.Close()
		return protocol.SnapshotMeta{}, nil, err
	}
	return meta, r, nil
}
