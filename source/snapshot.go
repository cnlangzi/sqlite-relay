package source

import (
	"context"
	"io"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// snapshotProvider records the failure of a snapshot.
//
// The protocol tells the peer that the snapshot failed with a short message.
// The runtime keeps the reason of the failure: the operator sees it in the
// statistics of the runtime.
type snapshotProvider struct {
	inner protocol.SnapshotProvider
	p     *Peer
}

// Snapshot writes a snapshot of the primary database.
func (s *snapshotProvider) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	meta, r, err := s.inner.Snapshot(ctx)
	if err != nil {
		s.p.setError(err)
	}
	return meta, r, err
}
