package backup

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// errPendingGone reports that the pending baseline of a worker was discarded.
var errPendingGone = errors.New("backup: the pending baseline is gone")

// Abort returns the channel that the protocol watches. Closing it ends the
// current session with ErrResyncRequired: the backup needs a new baseline.
func (a *applier) Abort() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.abortCh == nil {
		a.abortCh = make(chan struct{})
		a.abortClosed = false
	}
	return a.abortCh
}

// resetAbortLocked makes a fresh open abort channel for a new pending
// baseline or a restored session.
func (a *applier) resetAbortLocked() {
	if a.abortCh == nil || a.abortClosed {
		a.abortCh = make(chan struct{})
		a.abortClosed = false
	}
}

// closeAbortLocked ends the current session.
func (a *applier) closeAbortLocked() {
	if a.abortCh == nil {
		a.abortCh = make(chan struct{})
		a.abortClosed = false
	}
	if !a.abortClosed {
		close(a.abortCh)
		a.abortClosed = true
	}
}

// abandonPendingLocked discards the pending baseline, its temporary snapshot
// and its staging log. The old database is left untouched unless the baseline
// was already promoted; the backup asks for a new baseline.
//
// recordError reports that the reason of the discard is a failure of the
// verification or of the assembly.
//
// The caller holds the lock of the applier.
func (a *applier) abandonPendingLocked(recordError bool, closeSession bool) {
	p := a.st.Pending
	if p == nil {
		return
	}
	if a.pendingCancel != nil {
		a.pendingCancel()
		a.pendingCancel = nil
	}
	if closeSession {
		a.closeAbortLocked()
	}
	a.st.Pending = nil
	a.st.NeedsSnapshot = true
	a.needsSnapshot = true
	if a.idle != nil {
		close(a.idle)
		a.idle = nil
	}
	a.dirty = false
	if a.staging != nil {
		_ = a.staging.remove()
		a.staging = nil
	} else {
		_ = os.Remove(a.dbPath + ".staging")
	}
	if a.installer != nil {
		_ = a.installer.DiscardSnapshot()
	}
	a.signalStagingLocked()
	if !recordError {
		a.setVerifyError("")
	}
	a.syncStatusLocked()
}

// SealSnapshot finishes the download of a snapshot and starts the background
// verification and assembly of the baseline.
//
// The state of the backup records the pending baseline before the incremental
// session starts: the session stages the increments of the stream until the
// baseline is promoted and the staged increments are replayed.
func (a *applier) SealSnapshot(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.full {
		return errors.New("backup: the full mode does not seal an incremental baseline")
	}
	if a.paused {
		a.installer.Abort()
		return errors.New("backup: the backup is paused, the snapshot is not installed")
	}
	if a.st.Pending != nil {
		return errors.New("backup: a baseline is already pending")
	}
	if err := a.installer.Seal(ctx); err != nil {
		return err
	}
	meta, ok := a.installer.SealedSnapshot()
	if !ok {
		return errors.New("backup: the sealed snapshot is missing")
	}
	id := stagingIdentity{
		databaseID:  meta.DatabaseID,
		epoch:       meta.Epoch,
		baselineSeq: meta.BaselineSeq,
		pageSize:    meta.PageSize,
	}
	stg, err := createStaging(a.dbPath+".staging", id)
	if err != nil {
		_ = a.installer.DiscardSnapshot()
		return err
	}
	pending := &pendingState{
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
	a.st.Pending = pending
	a.st.NeedsSnapshot = false
	a.needsSnapshot = false
	a.signalStagingLocked()
	if err := writeState(a.statePath, a.st); err != nil {
		a.staging.close()
		_ = os.Remove(stg.path)
		a.staging = nil
		a.st.Pending = nil
		a.contentNeedsSnapshotLocked()
		_ = a.installer.DiscardSnapshot()
		a.syncStatusLocked()
		return err
	}
	a.resetAbortLocked()
	a.abortErr = nil
	a.setVerifyError("")
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	a.pendingCancel = cancel
	a.pendingDone = done
	go a.runPending(wctx, pending, done)
	a.syncStatusLocked()
	return nil
}

// contentNeedsSnapshotLocked marks that the backup has to take a new baseline.
//
// The caller holds the lock of the applier.
func (a *applier) contentNeedsSnapshotLocked() {
	a.st.NeedsSnapshot = true
	a.needsSnapshot = true
}

// runPending verifies the sealed snapshot, promotes it to the database and
// replays the staged increments into it.
func (a *applier) runPending(ctx context.Context, p *pendingState, done chan struct{}) {
	defer func() {
		a.mu.Lock()
		if a.pendingDone == done {
			a.pendingDone = nil
			a.pendingCancel = nil
		}
		a.mu.Unlock()
		close(done)
	}()
	if !a.verifyPending(ctx, p) {
		return
	}
	if !a.promotePending(ctx, p) {
		return
	}
	a.replayPending(ctx, p)
}

// updatePending applies fn to the pending baseline and persists the state.
func (a *applier) updatePending(ctx context.Context, p *pendingState, fn func(*pendingState)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.st.Pending != p || a.paused {
		return errPendingGone
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fn(p)
	if err := writeState(a.statePath, a.st); err != nil {
		return err
	}
	a.syncStatusLocked()
	return nil
}

// verifyPending checks the sealed snapshot and prepares it for the
// promotion.
func (a *applier) verifyPending(ctx context.Context, p *pendingState) bool {
	if err := ctx.Err(); err != nil {
		return false
	}
	a.mu.Lock()
	if a.st.Pending != p || a.paused {
		a.mu.Unlock()
		return false
	}
	stage := p.Stage
	checksum := p.Checksum
	checksumVerified := p.ChecksumVerified
	preparedSum := p.PreparedChecksum
	a.mu.Unlock()
	if stage == StageAssembling {
		return true
	}
	if stage != StageVerifying {
		if err := a.updatePending(ctx, p, func(p *pendingState) {
			p.Stage = StageVerifying
		}); err != nil {
			a.handlePendingError(ctx, p, err)
			return false
		}
	}
	if preparedSum != "" {
		// The file was verified before a restart. Its checksum proves that
		// the prepared file did not change.
		if err := a.installer.VerifyChecksum(ctx, preparedSum); err != nil {
			a.finishPending(ctx, p, err)
			return false
		}
		return true
	}
	if !checksumVerified {
		if err := a.installer.VerifyChecksum(ctx, checksum); err != nil {
			a.finishPending(ctx, p, err)
			return false
		}
		if err := a.updatePending(ctx, p, func(p *pendingState) {
			p.ChecksumVerified = true
		}); err != nil {
			a.handlePendingError(ctx, p, err)
			return false
		}
	}
	// The preparation rewrites the header of page 1 in place. It is
	// idempotent, so a crash between the rewrite and the record of its
	// checksum runs it again.
	if err := a.installer.PrepareSealed(ctx); err != nil {
		a.finishPending(ctx, p, err)
		return false
	}
	if err := a.installer.VerifySealed(ctx); err != nil {
		a.finishPending(ctx, p, err)
		return false
	}
	sum, err := a.installer.ChecksumSealed(ctx)
	if err != nil {
		a.finishPending(ctx, p, err)
		return false
	}
	if err := a.updatePending(ctx, p, func(p *pendingState) {
		p.PreparedChecksum = sum
	}); err != nil {
		a.handlePendingError(ctx, p, err)
		return false
	}
	return true
}

// handlePendingError ends the pending baseline unless the context of the
// operation was cancelled or the baseline was already discarded.
func (a *applier) handlePendingError(ctx context.Context, p *pendingState, err error) {
	if err == nil || ctx.Err() != nil || errors.Is(err, errPendingGone) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	a.failPending(ctx, p, err)
}

// finishPending reports a failure of the verification or of the assembly.
func (a *applier) finishPending(ctx context.Context, p *pendingState, err error) {
	if err == nil {
		return
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errPendingGone) {
		return
	}
	a.failPending(ctx, p, err)
}

// failPending abandons the pending baseline and reports the failure.
func (a *applier) failPending(ctx context.Context, p *pendingState, err error) {
	if ctx.Err() != nil {
		return
	}
	a.mu.Lock()
	if a.st.Pending != p {
		a.mu.Unlock()
		return
	}
	a.abortErr = err
	a.setVerifyError(err.Error())
	a.abandonPendingLocked(true, true)
	_ = writeState(a.statePath, a.st)
	a.syncStatusLocked()
	callback := a.onSnapshotFailed
	a.mu.Unlock()
	if callback != nil {
		callback(err)
	}
}

// promotePending promotes the verified snapshot to the backup database.
func (a *applier) promotePending(ctx context.Context, p *pendingState) bool {
	a.mu.Lock()
	if a.st.Pending != p || a.paused || ctx.Err() != nil {
		a.mu.Unlock()
		return false
	}
	if p.Stage == StageAssembling {
		a.applied = a.st.AppliedSeq
		a.pending = a.st.AppliedSeq
		a.dirty = false
		if a.file == nil {
			if err := a.open(); err != nil {
				a.mu.Unlock()
				a.failPending(ctx, p, err)
				return false
			}
		}
		a.statMu.Lock()
		a.status.snapshotAt = time.Now()
		a.status.snapshotSize = int64(p.SnapshotBytes)
		a.status.snapshots++
		a.status.verifyError = ""
		a.statMu.Unlock()
		a.syncStatusLocked()
		callback := a.onInstalled
		a.mu.Unlock()
		if callback != nil {
			callback()
		}
		return true
	}
	preparedSum := p.PreparedChecksum
	if preparedSum == "" {
		a.mu.Unlock()
		a.failPending(ctx, p, errors.New("backup: the snapshot was not verified"))
		return false
	}
	if err := a.installer.PromoteSealed(ctx, preparedSum); err != nil {
		a.mu.Unlock()
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		a.failPending(ctx, p, err)
		return false
	}
	a.applied = p.BaselineSeq
	a.pending = p.BaselineSeq
	a.dirty = false
	if a.idle != nil {
		close(a.idle)
		a.idle = nil
	}
	p.Stage = StageAssembling
	if err := writeState(a.statePath, a.st); err != nil {
		a.mu.Unlock()
		a.failPending(ctx, p, err)
		return false
	}
	if err := a.open(); err != nil {
		a.mu.Unlock()
		a.failPending(ctx, p, err)
		return false
	}
	a.statMu.Lock()
	a.status.snapshotAt = time.Now()
	a.status.snapshotSize = int64(p.SnapshotBytes)
	a.status.snapshots++
	a.status.verifyError = ""
	a.statMu.Unlock()
	a.syncStatusLocked()
	callback := a.onInstalled
	a.mu.Unlock()
	if callback != nil {
		callback()
	}
	return true
}

// replayPending replays the staged transactions into the promoted database
// while new segments continue to arrive in the staging log.
func (a *applier) replayPending(ctx context.Context, p *pendingState) {
	a.mu.Lock()
	if a.st.Pending != p || a.staging == nil || a.paused {
		a.mu.Unlock()
		return
	}
	path := a.staging.path
	nextSeq := p.BaselineSeq + 1
	if a.applied > p.StagedSeq {
		a.mu.Unlock()
		a.failPending(ctx, p, fmt.Errorf("backup: the database is at %d, the staging log holds %d", a.applied, p.StagedSeq))
		return
	}
	a.mu.Unlock()
	rf, err := os.Open(path)
	if err != nil {
		a.failPending(ctx, p, fmt.Errorf("backup: open the staging log for the replay: %w", err))
		return
	}
	defer func() { _ = rf.Close() }()
	var readOff int64
	for {
		if ctx.Err() != nil {
			return
		}
		a.mu.Lock()
		if a.st.Pending != p || a.paused {
			a.mu.Unlock()
			return
		}
		stg := a.staging
		if stg == nil {
			a.mu.Unlock()
			return
		}
		committed := stg.committed
		if readOff < committed {
			seg, next, err := readStagingRecord(rf, readOff, committed)
			if err != nil {
				a.mu.Unlock()
				a.failPending(ctx, p, fmt.Errorf("backup: read the staging log: %w", err))
				return
			}
			if err := stg.id.validateSegment(seg); err != nil {
				a.mu.Unlock()
				a.failPending(ctx, p, err)
				return
			}
			appliedAny := false
			for _, tx := range seg.Txs {
				if tx.Seq != nextSeq {
					err := fmt.Errorf("%w: the staged transaction %d does not follow %d", errStagingInvalid, tx.Seq, nextSeq-1)
					a.mu.Unlock()
					a.failPending(ctx, p, err)
					return
				}
				nextSeq++
				if tx.Seq <= a.applied {
					continue
				}
				if tx.Seq != a.pending+1 {
					err := fmt.Errorf("%w: the staged transaction %d does not follow %d", errStagingInvalid, tx.Seq, a.pending)
					a.mu.Unlock()
					a.failPending(ctx, p, err)
					return
				}
				if err := a.applyTx(tx); err != nil {
					a.noteApplyError()
					a.mu.Unlock()
					a.failPending(ctx, p, err)
					return
				}
				appliedAny = true
			}
			if appliedAny {
				if err := a.flush(); err != nil {
					a.mu.Unlock()
					a.failPending(ctx, p, err)
					return
				}
			}
			readOff = next
			a.mu.Unlock()
			continue
		}
		if stg.recOpen {
			notify := a.stagingWaitLocked()
			a.mu.Unlock()
			select {
			case <-notify:
			case <-ctx.Done():
				return
			}
			continue
		}
		if a.applied == p.StagedSeq && readOff == committed {
			if err := a.finishAssemblyLocked(p); err != nil {
				a.mu.Unlock()
				a.failPending(ctx, p, err)
				return
			}
			a.mu.Unlock()
			return
		}
		if a.applied > p.StagedSeq {
			a.mu.Unlock()
			a.failPending(ctx, p, fmt.Errorf("backup: the database is at %d, the staging log holds %d", a.applied, p.StagedSeq))
			return
		}
		if a.applied < p.StagedSeq {
			a.mu.Unlock()
			a.failPending(ctx, p, fmt.Errorf("backup: the database stopped at %d, the staging log holds %d", a.applied, p.StagedSeq))
			return
		}
		notify := a.stagingWaitLocked()
		a.mu.Unlock()
		select {
		case <-notify:
		case <-ctx.Done():
			return
		}
	}
}

// finishAssemblyLocked ends the assembly: the staging log is removed and the
// pending baseline becomes the baseline of the backup.
//
// The caller holds the lock of the applier.
func (a *applier) finishAssemblyLocked(p *pendingState) error {
	if a.st.Pending != p {
		return nil
	}
	if a.applied != p.StagedSeq {
		return fmt.Errorf("backup: the assembly stopped at %d, the staging log holds %d", a.applied, p.StagedSeq)
	}
	a.st.Pending = nil
	a.st.NeedsSnapshot = false
	a.needsSnapshot = false
	if err := writeState(a.statePath, a.st); err != nil {
		a.st.Pending = p
		return err
	}
	if a.staging != nil {
		_ = a.staging.remove()
		a.staging = nil
	}
	a.signalStagingLocked()
	a.setVerifyError("")
	a.syncStatusLocked()
	return nil
}

// SnapshotSink methods: the full mode and direct tests install a snapshot
// synchronously.
var _ protocol.SnapshotSink = (*applier)(nil)
var _ protocol.SnapshotSealer = (*applier)(nil)
var _ protocol.Aborter = (*applier)(nil)
