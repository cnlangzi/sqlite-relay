package backup

import (
	"context"
	"encoding/hex"
	"os"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// recoverPending recovers the pending baseline of the state file.
//
// It adopts a complete temporary snapshot that is on the disk, recovers the
// staged increments and reports the pending baseline whose background work has
// to start. A pending baseline that cannot be proven to match its snapshot
// and its staging log is discarded and the backup asks for a new baseline.
func (a *applier) recoverPending() (*pendingState, error) {
	stagingPath := a.dbPath + ".staging"
	if a.st.Pending == nil {
		_ = os.Remove(stagingPath)
		if !a.full && !a.st.Paused && a.st.Phase != PhaseInstalling {
			if meta, ok := a.installer.LoadSealed(); ok {
				if !a.metaMatches(meta) {
					// The complete snapshot belongs to another stream or
					// shape: it is not a baseline of this backup. The old
					// database is kept and a new baseline is requested.
					_ = a.installer.DiscardSnapshot()
					a.st.NeedsSnapshot = true
					a.needsSnapshot = true
					a.syncStatusLocked()
					if werr := writeState(a.statePath, a.st); werr != nil {
						return nil, werr
					}
					return nil, nil
				}
				id := stagingIdentity{
					databaseID:  meta.DatabaseID,
					epoch:       meta.Epoch,
					baselineSeq: meta.BaselineSeq,
					pageSize:    meta.PageSize,
				}
				stg, err := recoverStaging(stagingPath, id)
				if err != nil {
					// A staging log that does not belong to the snapshot
					// cannot be recovered: the snapshot is thrown away and
					// the backup asks for a new baseline.
					_ = a.installer.DiscardSnapshot()
					_ = os.Remove(stagingPath)
					a.st.NeedsSnapshot = true
					a.needsSnapshot = true
					a.syncStatusLocked()
					if werr := writeState(a.statePath, a.st); werr != nil {
						return nil, werr
					}
					return nil, nil
				}
				p := &pendingState{
					Stage:         StageSealed,
					StreamID:      meta.StreamID,
					Epoch:         meta.Epoch,
					BaselineSeq:   meta.BaselineSeq,
					PageSize:      meta.PageSize,
					SnapshotBytes: meta.Bytes,
					Checksum:      hex.EncodeToString(meta.Checksum[:]),
					StagedSeq:     meta.BaselineSeq,
				}
				a.staging = stg
				a.st.Pending = p
				a.st.NeedsSnapshot = false
				a.needsSnapshot = false
				a.syncStatusLocked()
				if err := writeState(a.statePath, a.st); err != nil {
					stg.close()
					a.staging = nil
					a.st.Pending = nil
					return nil, err
				}
				return p, nil
			}
		}
		if a.st.NeedsSnapshot {
			a.needsSnapshot = true
		}
		a.syncStatusLocked()
		return nil, nil
	}

	p := a.st.Pending
	if a.st.Paused || a.full || !validPendingStage(p) {
		a.discardRecoveredPendingLocked()
		if err := writeState(a.statePath, a.st); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if baselinePromoted(a.st, p) {
		p.Stage = StageAssembling
		id := stagingIdentity{
			databaseID:  segment.DatabaseID(a.st.DatabaseID),
			epoch:       p.Epoch,
			baselineSeq: p.BaselineSeq,
			pageSize:    p.PageSize,
		}
		if _, err := os.Stat(stagingPath); os.IsNotExist(err) {
			if p.StagedSeq > a.st.AppliedSeq {
				a.discardRecoveredPendingLocked()
				if werr := writeState(a.statePath, a.st); werr != nil {
					return nil, werr
				}
				return nil, nil
			}
			// The replay finished before the process stopped: the pending
			// baseline is complete.
			a.st.Pending = nil
			a.st.NeedsSnapshot = false
			a.needsSnapshot = false
			a.syncStatusLocked()
			if err := writeState(a.statePath, a.st); err != nil {
				return nil, err
			}
			return nil, nil
		} else if err != nil {
			return nil, err
		}
		stg, err := recoverStaging(stagingPath, id)
		if err != nil {
			a.discardRecoveredPendingLocked()
			if werr := writeState(a.statePath, a.st); werr != nil {
				return nil, werr
			}
			return nil, nil
		}
		maxStaged := p.StagedSeq
		if stg.stagedSeq > maxStaged {
			maxStaged = stg.stagedSeq
		}
		if stg.stagedSeq < p.StagedSeq || maxStaged < p.BaselineSeq || a.st.AppliedSeq > maxStaged || a.st.AppliedSeq < p.BaselineSeq {
			stg.close()
			a.discardRecoveredPendingLocked()
			if werr := writeState(a.statePath, a.st); werr != nil {
				return nil, werr
			}
			return nil, nil
		}
		p.StagedSeq = maxStaged
		p.StagingBytes = uint64(stg.committed)
		a.staging = stg
		a.applied = a.st.AppliedSeq
		a.pending = a.st.AppliedSeq
		a.st.NeedsSnapshot = false
		a.needsSnapshot = false
		a.syncStatusLocked()
		if err := writeState(a.statePath, a.st); err != nil {
			stg.close()
			a.staging = nil
			return nil, err
		}
		return p, nil
	}

	if p.Stage == StageAssembling {
		// The baseline was not promoted: the assembled database is not the
		// database of the pending snapshot.
		a.discardRecoveredPendingLocked()
		if err := writeState(a.statePath, a.st); err != nil {
			return nil, err
		}
		return nil, nil
	}
	meta, ok := a.installer.LoadSealed()
	if !ok || !a.pendingMatches(p, meta) {
		a.discardRecoveredPendingLocked()
		if err := writeState(a.statePath, a.st); err != nil {
			return nil, err
		}
		return nil, nil
	}
	id := stagingIdentity{
		databaseID:  meta.DatabaseID,
		epoch:       meta.Epoch,
		baselineSeq: meta.BaselineSeq,
		pageSize:    meta.PageSize,
	}
	if _, err := os.Stat(stagingPath); os.IsNotExist(err) {
		if p.StagedSeq > p.BaselineSeq || p.StagingBytes > 0 {
			a.discardRecoveredPendingLocked()
			if werr := writeState(a.statePath, a.st); werr != nil {
				return nil, werr
			}
			return nil, nil
		}
	} else if err != nil {
		return nil, err
	}
	stg, err := recoverStaging(stagingPath, id)
	if err != nil || stg.stagedSeq < p.StagedSeq || p.StagedSeq < p.BaselineSeq {
		if stg != nil {
			stg.close()
		}
		a.discardRecoveredPendingLocked()
		if werr := writeState(a.statePath, a.st); werr != nil {
			return nil, werr
		}
		return nil, nil
	}
	if stg.stagedSeq > p.StagedSeq {
		p.StagedSeq = stg.stagedSeq
	}
	p.StagingBytes = uint64(stg.committed)
	a.staging = stg
	a.applied = a.st.AppliedSeq
	a.pending = a.st.AppliedSeq
	a.st.NeedsSnapshot = false
	a.needsSnapshot = false
	a.syncStatusLocked()
	if err := writeState(a.statePath, a.st); err != nil {
		stg.close()
		a.staging = nil
		return nil, err
	}
	return p, nil
}

// validPendingStage reports whether the stage of a pending baseline is known.
func validPendingStage(p *pendingState) bool {
	switch p.Stage {
	case StageSealed, StageVerifying, StageAssembling:
		return p.PageSize != 0
	}
	return false
}

// baselinePromoted reports whether the state holds the promoted baseline of
// the pending snapshot.
func baselinePromoted(st *state, p *pendingState) bool {
	return st.Phase == PhaseReady && p.PreparedChecksum != "" &&
		st.SnapshotSHA256 == p.PreparedChecksum &&
		st.StreamID == p.StreamID && st.Epoch == p.Epoch &&
		st.PageSize == p.PageSize && st.SnapshotBytes == p.SnapshotBytes &&
		st.AppliedSeq >= p.BaselineSeq
}

// metaMatches reports whether a snapshot manifest belongs to the backup.
func (a *applier) metaMatches(meta protocol.SnapshotMeta) bool {
	return meta.DatabaseID == segment.DatabaseID(a.st.DatabaseID) &&
		meta.StreamID == a.st.StreamID &&
		meta.FormatVersion == 1 &&
		meta.PageSize != 0 && meta.Bytes%uint64(meta.PageSize) == 0
}

// pendingMatches reports whether the pending baseline describes the snapshot.
func (a *applier) pendingMatches(p *pendingState, meta protocol.SnapshotMeta) bool {
	if !a.metaMatches(meta) {
		return false
	}
	return meta.StreamID == p.StreamID && meta.Epoch == p.Epoch &&
		meta.BaselineSeq == p.BaselineSeq && meta.PageSize == p.PageSize &&
		meta.Bytes == p.SnapshotBytes && hex.EncodeToString(meta.Checksum[:]) == p.Checksum
}

// discardRecoveredPendingLocked discards a pending baseline that cannot be
// recovered. The old database is kept and the backup asks for a new baseline.
//
// The caller holds the lock of the applier.
func (a *applier) discardRecoveredPendingLocked() {
	a.st.Pending = nil
	a.st.NeedsSnapshot = true
	a.needsSnapshot = true
	if a.staging != nil {
		_ = a.staging.remove()
		a.staging = nil
	} else {
		_ = os.Remove(a.dbPath + ".staging")
	}
	if a.installer != nil {
		_ = a.installer.DiscardSnapshot()
	}
	a.syncStatusLocked()
}

// startRecoveredPending starts the background work of the recovered pending
// baseline.
func (a *applier) startRecoveredPending(ctx context.Context, p *pendingState) {
	a.mu.Lock()
	if a.st.Pending != p {
		a.mu.Unlock()
		return
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	a.pendingCancel = cancel
	a.pendingDone = done
	go a.runPending(wctx, p, done)
	a.mu.Unlock()
}
