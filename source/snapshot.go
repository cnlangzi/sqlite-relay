package source

import (
	"context"
	"io"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// snapshotProvider arms the capture when a peer takes a baseline.
//
// The protocol tells the peer that the snapshot failed with a short message.
// The runtime keeps the reason of the failure: the operator sees it in the
// statistics of the runtime.
type snapshotProvider struct {
	inner protocol.SnapshotProvider
	p     *Peer
}

// Snapshot writes a snapshot of the primary database.
//
// The baseline is the anchor of the chain: the capture continues after the
// boundary of the baseline and the increments that follow it enter the chain.
//
// A full peer does not consume the chain: it takes a copy of the primary
// database and it comes back for the next one. Its copy is not the baseline
// of the chain and the capture does not start for it.
func (s *snapshotProvider) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	// The file of the cached baseline is of no use when the chain of the
	// segments has no anchor: the database may have changed since it was
	// written and the chain does not cover the changes in between. A full
	// peer wants the database as it is now: the baseline of the chain is
	// not a copy of it.
	if !s.p.drv.Capturing() || s.p.fullPeerConnected() {
		s.p.prod.Release()
	}
	meta, r, err := s.inner.Snapshot(ctx)
	if err != nil {
		s.p.setError(err)
		return meta, r, err
	}
	if s.p.consumesChain() {
		s.p.drv.StartCapture()
		s.p.clearSnapshotRequired()
	}
	return meta, r, nil
}
