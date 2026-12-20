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
// The baseline is the anchor of the stream: the capture continues after the
// boundary of the baseline and the increments that follow it enter the stream.
//
// A full peer does not consume the stream: it takes a copy of the primary
// database and it comes back for the next one. Its copy is not the baseline
// of the stream and the capture does not start for it.
func (s *snapshotProvider) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	// The runtime is paused: it produces no baseline. The peer asks again
	// when the runtime is resumed.
	if s.p.isPaused() {
		return protocol.SnapshotMeta{}, nil, errPeersPaused
	}
	// The file of the cached baseline is of no use when the stream of the
	// segments has no anchor: the database may have changed since it was
	// written and the stream does not cover the changes in between. A full
	// peer wants the database as it is now: the baseline of the stream is
	// not a copy of it.
	if !s.p.drv.Capturing() || s.p.fullPeerConnected() {
		s.p.prod.Release()
	}
	meta, r, err := s.inner.Snapshot(ctx)
	if err != nil {
		s.p.setError(err)
		return meta, r, err
	}
	if s.p.consumesStream() {
		// The capture may not be opened while the runtime is paused: the
		// check and the opening of the capture happen under the same lock.
		if err := s.p.armCapture(); err != nil {
			_ = r.Close()
			return protocol.SnapshotMeta{}, nil, err
		}
	}
	return meta, r, nil
}
