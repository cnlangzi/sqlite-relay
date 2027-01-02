package backup

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// Errors of the package.
var (
	// ErrSnapshotRequired reports that the backup has no baseline and
	// that it needs a snapshot of the primary database.
	ErrSnapshotRequired = relay.ErrSnapshotRequired
	// ErrClosed reports that the file of the backup database is closed.
	ErrClosed = errors.New("backup: the backup database is closed")
	// ErrPageSize reports that the pages of a transaction do not fit the
	// backup database.
	ErrPageSize = errors.New("backup: the page size does not fit the backup database")
)

// The offsets of the header of page 1 of a SQLite database.
const (
	// headerWriteVersion is the offset of the write version of the file.
	headerWriteVersion = 18
	// headerReadVersion is the offset of the read version of the file.
	headerReadVersion = 19
	// headerChangeCounter is the offset of the change counter of the file.
	headerChangeCounter = 24
	// headerPageCount is the offset of the size of the database in pages.
	headerPageCount = 28
	// headerVersionValidFor is the offset of the number that tells whether
	// the size of the database in the header is valid.
	headerVersionValidFor = 92
	// headerSize is the size of the header of page 1.
	headerSize = 100
)

// applierStatus is the live progress of the applier. It is guarded by a lock
// of its own so that a reader never waits for the verification or the replay
// of a pending baseline.
type applierStatus struct {
	applied      uint64
	staged       uint64
	stagingBytes uint64
	durable      uint64
	epoch        uint64
	stage        string
	verifying    bool
	verifyError  string
	snapshotAt   time.Time
	snapshotSize int64
	snapshots    int
	applyErrors  uint64
}

// applier applies the increments of the stream to the backup database.
//
// While the backup is in sync the applier holds no connection to the backup
// database: it writes the pages of the transactions into the file of the
// backup and it makes the file durable at the boundary of a segment. The
// applied sequence number is persisted with the file, so that an
// acknowledgement is only sent when both of them are durable.
//
// A pending baseline stages the increments of the stream in a log next to the
// database while the snapshot is verified. The durable frontier is the
// highest sequence number that is durable in the database or in the staging
// log: it is the sequence number the protocol reports as applied.
type applier struct {
	// mu guards the state of the applier.
	mu sync.Mutex

	dir       string
	dbPath    string
	statePath string

	// st is the state of the backup.
	st *state
	// installer installs the baseline of the backup.
	installer *relay.Installer

	// file is the file of the backup database. It is nil while the
	// backup is paused or while it has no baseline.
	file *os.File

	// staging is the log of the increments staged while the baseline is
	// verified or assembled.
	staging *stagingLog
	// stagingNotify wakes the replay loop when a staging record is
	// complete or the pending baseline is discarded.
	stagingNotify chan struct{}
	// pendingCancel cancels the background work of the pending baseline.
	pendingCancel context.CancelFunc
	// pendingDone is closed when the background work of the pending
	// baseline ends.
	pendingDone chan struct{}
	// abortCh is closed when the sink requires a new snapshot. The
	// protocol watches it and ends the session with ErrResyncRequired.
	abortCh     chan struct{}
	abortClosed bool
	// abortErr is the failure that ended the pending baseline. The peer
	// reports it as the reason of the new baseline.
	abortErr error

	// applied is the sequence number that is applied and persisted.
	applied uint64
	// pending is the sequence number of the last applied transaction. It
	// is persisted with the next flush.
	pending uint64
	// dirty reports that pages were written that are not durable yet.
	dirty bool
	// idle is closed when the applier has nothing to flush. It is nil
	// when the applier is idle.
	idle chan struct{}
	// paused reports that the applier does not write to the backup
	// database.
	paused bool
	// resume is closed when the applier is resumed.
	resume chan struct{}
	// needsSnapshot reports that the backup needs a new baseline.
	needsSnapshot bool
	// full reports that the backup takes a copy of the primary database on
	// every connection instead of the increments of the stream.
	full bool
	// epoch is the generation of the stream the source is part of. It is
	// zero while the peer does not know it.
	epoch uint64
	// onInstalled is called when a snapshot was installed. It is nil when
	// the peer does not watch the baseline.
	onInstalled func()
	// onSnapshotFailed is called when the verification or the assembly of
	// a pending baseline failed. It is nil when the peer does not watch the
	// baseline.
	onSnapshotFailed func(error)

	// statMu guards status. It is never held while the applier does work.
	statMu sync.Mutex
	status applierStatus
}

// open opens the file of the backup database.
//
// The caller holds the lock of the applier.
func (a *applier) open() error {
	f, err := os.OpenFile(a.dbPath, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("backup: open the backup database: %w", err)
	}
	a.file = f
	return nil
}

// check verifies that the file of the backup database belongs to the backup
// and that nobody else holds it.
//
// A journal, a write-ahead log or a shared memory file next to the backup
// database means that another process has the database open. The relay
// writes the file of the backup database while it is in sync, a process that
// reads it at the same time sees a torn page.
func (a *applier) check() error {
	for _, name := range []string{"-journal", "-wal", "-shm"} {
		if _, err := os.Stat(a.dbPath + name); err == nil {
			return fmt.Errorf("backup: the backup database has a %s file, the connections of the business have to be closed before the relay writes the backup database", name)
		}
	}
	f, err := os.Open(a.dbPath)
	if err != nil {
		return fmt.Errorf("backup: open the backup database: %w", err)
	}
	defer func() { _ = f.Close() }()
	return checkSize(f, a.st.PageSize)
}

// syncStatusLocked publishes the durable progress and the stage of the
// applier. The caller holds the lock of the applier.
func (a *applier) syncStatusLocked() {
	a.statMu.Lock()
	defer a.statMu.Unlock()
	a.status.applied = a.applied
	if p := a.st.Pending; p != nil {
		a.status.staged = p.StagedSeq
		a.status.stagingBytes = p.StagingBytes
		// The old database may belong to another epoch or baseline; only
		// the pending baseline and its staging log are the durable frontier.
		durable := p.StagedSeq
		if p.BaselineSeq > durable {
			durable = p.BaselineSeq
		}
		a.status.durable = durable
		a.status.epoch = p.Epoch
		a.status.stage = p.Stage
		a.status.verifying = p.Stage == StageVerifying
		return
	}
	a.status.staged = 0
	a.status.stagingBytes = 0
	a.status.durable = a.applied
	a.status.epoch = a.st.Epoch
	a.status.stage = ""
	a.status.verifying = false
}

// stagingWaitLocked returns the channel that is closed when the staging log
// changes. The caller holds the lock of the applier.
func (a *applier) stagingWaitLocked() chan struct{} {
	if a.stagingNotify == nil {
		a.stagingNotify = make(chan struct{})
	}
	return a.stagingNotify
}

// statusSnapshot returns a copy of the live progress of the applier.
func (a *applier) statusSnapshot() applierStatus {
	a.statMu.Lock()
	defer a.statMu.Unlock()
	return a.status
}

// noteApplyError counts a transaction that could not be applied.
func (a *applier) noteApplyError() {
	a.statMu.Lock()
	a.status.applyErrors++
	a.statMu.Unlock()
}

// setVerifyError records the description of the last failure of a pending
// baseline. It is empty while no verification failed.
func (a *applier) setVerifyError(msg string) {
	a.statMu.Lock()
	a.status.verifyError = msg
	a.statMu.Unlock()
}

// Apply applies a transaction of the stream.
//
// The pages of the transaction are written into the file of the backup
// database. The transaction is durable when the applier is flushed, the
// protocol flushes it at the boundary of a segment.
//
// A pending baseline stages the transaction in the staging log instead of
// writing the backup database. While the staging log is full, the call waits
// for the pending baseline to release it: the durable frontier does not move
// and the source keeps the segments above it.
//
// The applier does not write while it is paused: the call waits for the
// resume.
//
// A backup in the full mode holds a copy of the primary database: it does
// not apply the increments of the stream and the call fails.
func (a *applier) Apply(ctx context.Context, tx segment.Tx) error {
	for {
		a.mu.Lock()
		if a.full {
			a.mu.Unlock()
			return errors.New("backup: the backup holds a copy of the database, it does not apply the increments of the stream")
		}
		if !a.paused {
			var err error
			switch {
			case a.st.Pending != nil:
				err = a.stageTxLocked(tx)
				if err != nil {
					a.noteApplyError()
					if errors.Is(err, errStagingFull) {
						notify := a.stagingWaitLocked()
						a.mu.Unlock()
						select {
						case <-notify:
							continue
						case <-ctx.Done():
							return ctx.Err()
						}
					}
				}
			case a.needsSnapshot || a.st.Phase != PhaseReady:
				err = fmt.Errorf("%w: the backup needs a new baseline", protocol.ErrResyncRequired)
			default:
				err = a.applyTx(tx)
				if err != nil {
					a.noteApplyError()
				}
			}
			a.mu.Unlock()
			return err
		}
		if err := a.waitResumed(ctx); err != nil {
			return err
		}
	}
}

// waitResumed waits until the applier is resumed.
//
// The caller holds the lock of the applier, the lock is released while the
// applier waits. The lock is not taken again: the caller takes it when it
// looks at the state of the applier.
func (a *applier) waitResumed(ctx context.Context) error {
	resume := a.resume
	a.mu.Unlock()
	select {
	case <-resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stageTxLocked stages a transaction of the stream in the staging log.
//
// The caller holds the lock of the applier.
func (a *applier) stageTxLocked(tx segment.Tx) error {
	p := a.st.Pending
	if p == nil {
		return errors.New("backup: no baseline is pending")
	}
	if a.staging == nil {
		return errors.New("backup: the staging log is not open")
	}
	if tx.Seq <= a.staging.stagedSeq || (a.staging.recOpen && tx.Seq <= a.staging.lastBufSeq) {
		return nil
	}
	if len(tx.Pages) == 0 {
		return fmt.Errorf("backup: the transaction %d holds no page", tx.Seq)
	}
	size := uint32(len(tx.Pages[0].Data))
	if p.PageSize != size {
		return fmt.Errorf("%w: the pages of the transaction are %d bytes long, the baseline holds pages of %d bytes", ErrPageSize, size, p.PageSize)
	}
	if tx.CommitPages == 0 {
		return fmt.Errorf("backup: the transaction %d holds no page count", tx.Seq)
	}
	for _, pg := range tx.Pages {
		if uint32(len(pg.Data)) != size {
			return fmt.Errorf("%w: the page %d holds %d bytes, the page size is %d", ErrPageSize, pg.Pgno, len(pg.Data), size)
		}
		if pg.Pgno == 0 || pg.Pgno > tx.CommitPages {
			return fmt.Errorf("backup: the transaction %d holds the page %d, the database has %d pages", tx.Seq, pg.Pgno, tx.CommitPages)
		}
	}
	err := a.staging.apply(tx)
	if errors.Is(err, errStagingFull) && a.staging.recOpen {
		// The open record holds the completed transactions of the earlier
		// segment that was not flushed yet. It becomes durable before the
		// staging log refuses the transaction: the durable frontier and the
		// replay keep moving up to the bound.
		if ferr := a.flushStagingLocked(); ferr != nil {
			return ferr
		}
	}
	return err
}

// applyTx writes the pages of a transaction into the backup database.
//
// The caller holds the lock of the applier.
func (a *applier) applyTx(tx segment.Tx) error {
	if a.file == nil {
		return ErrClosed
	}
	if len(tx.Pages) == 0 {
		return fmt.Errorf("backup: the transaction %d holds no page", tx.Seq)
	}
	size := uint32(len(tx.Pages[0].Data))
	if a.st.PageSize == 0 {
		a.st.PageSize = size
	}
	if a.st.PageSize != size {
		return fmt.Errorf("%w: the pages of the transaction are %d bytes long, the backup holds pages of %d bytes", ErrPageSize, size, a.st.PageSize)
	}
	if tx.CommitPages == 0 {
		return fmt.Errorf("backup: the transaction %d holds no page count", tx.Seq)
	}
	for _, p := range tx.Pages {
		if uint32(len(p.Data)) != size {
			return fmt.Errorf("%w: the page %d holds %d bytes, the page size is %d", ErrPageSize, p.Pgno, len(p.Data), size)
		}
		if p.Pgno == 0 || p.Pgno > tx.CommitPages {
			return fmt.Errorf("backup: the transaction %d holds the page %d, the database has %d pages", tx.Seq, p.Pgno, tx.CommitPages)
		}
		offset := int64(p.Pgno-1) * int64(size)
		if _, err := a.file.WriteAt(p.Data, offset); err != nil {
			return fmt.Errorf("backup: write the page %d: %w", p.Pgno, err)
		}
	}
	if err := a.file.Truncate(int64(tx.CommitPages) * int64(size)); err != nil {
		return fmt.Errorf("backup: cut the backup database: %w", err)
	}
	if err := normalizeHeader(a.file, tx.CommitPages); err != nil {
		return err
	}
	a.pending = tx.Seq
	a.dirty = true
	if a.idle == nil {
		a.idle = make(chan struct{})
	}
	return nil
}

// Flush makes the applied transactions durable.
//
// The file of the backup database is synced and the applied sequence number
// is written to the state file. The state file is the memory of the backup:
// a transaction that is not persisted is applied again after a restart.
//
// A pending baseline flushes the open staging record instead.
func (a *applier) Flush(ctx context.Context) error {
	for {
		a.mu.Lock()
		if !a.paused {
			var err error
			if a.st.Pending != nil {
				err = a.flushStagingLocked()
			} else {
				err = a.flush()
			}
			a.mu.Unlock()
			return err
		}
		if err := a.waitResumed(ctx); err != nil {
			return err
		}
	}
}

// flushStagingLocked makes the open staging record durable and advances the
// staged sequence number.
//
// The caller holds the lock of the applier.
func (a *applier) flushStagingLocked() error {
	if a.staging == nil || !a.staging.recOpen {
		return nil
	}
	if err := a.staging.flush(); err != nil {
		a.syncStatusLocked()
		return err
	}
	if p := a.st.Pending; p != nil {
		p.StagedSeq = a.staging.stagedSeq
		p.StagingBytes = uint64(a.staging.committed)
		if err := writeState(a.statePath, a.st); err != nil {
			a.syncStatusLocked()
			return err
		}
	}
	a.syncStatusLocked()
	a.signalStagingLocked()
	return nil
}

// signalStagingLocked wakes the replay loop.
//
// The caller holds the lock of the applier.
func (a *applier) signalStagingLocked() {
	if a.stagingNotify != nil {
		close(a.stagingNotify)
	}
	a.stagingNotify = make(chan struct{})
}

// flush makes the applied transactions durable.
//
// The caller holds the lock of the applier.
func (a *applier) flush() error {
	if !a.dirty {
		a.syncStatusLocked()
		return nil
	}
	if a.file != nil {
		if err := a.file.Sync(); err != nil {
			return fmt.Errorf("backup: sync the backup database: %w", err)
		}
	}
	a.st.AppliedSeq = a.pending
	if err := writeState(a.statePath, a.st); err != nil {
		return err
	}
	a.applied = a.pending
	a.dirty = false
	a.syncStatusLocked()
	if a.idle != nil {
		close(a.idle)
		a.idle = nil
	}
	return nil
}

// AppliedSeq returns the sequence number the backup applied and persisted.
//
// A pending baseline reports its durable frontier: the highest sequence
// number that is durable in the staging log or in the database.
func (a *applier) AppliedSeq(ctx context.Context) (uint64, error) {
	a.statMu.Lock()
	defer a.statMu.Unlock()
	return a.status.durable, nil
}

// Epoch returns the generation of the stream the backup is part of.
//
// A pending baseline belongs to the epoch of its snapshot.
func (a *applier) Epoch() uint64 {
	a.statMu.Lock()
	defer a.statMu.Unlock()
	return a.status.epoch
}

// NeedsSnapshot reports whether the backup needs a baseline.
//
// A paused backup does not ask for a snapshot: the business reads the
// backup database and the file may not be replaced under its feet. The
// backup asks for the snapshot when it is resumed.
//
// A backup that holds a complete sealed snapshot does not ask for a new
// snapshot while the baseline is pending.
//
// A backup in the full mode asks for a snapshot on every connection: it
// holds a copy of the primary database and not the increments of the stream.
func (a *applier) NeedsSnapshot() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.paused {
		return false
	}
	if a.full {
		return true
	}
	if a.needsSnapshot {
		return true
	}
	if a.st.Pending != nil {
		return false
	}
	return a.st.Phase != PhaseReady
}

// Pause stops the applier at the boundary of a segment.
//
// The applier waits for the segment that is applied to end, it makes the
// applied sequence number durable and it closes the file of the backup
// database. The file is not touched any more until the applier is resumed.
//
// A pending baseline is abandoned: its temporary snapshot and its staging
// log are discarded and the old database is kept.
//
// The state of the backup is written before the file is closed: a backup
// that is killed in between does not open the database again.
func (a *applier) Pause(ctx context.Context) error {
	for {
		a.mu.Lock()
		var done chan struct{}
		abandoned := false
		if a.st.Pending != nil {
			a.abandonPendingLocked(false, false)
			abandoned = true
			done = a.pendingDone
		} else if a.installer != nil && a.installer.HasSnapshot() {
			// An unfinished download or a sealed snapshot is discarded:
			// the snapshot may not replace the database while the backup
			// is paused. A new baseline is taken after the resume.
			a.installer.Abort()
			a.contentNeedsSnapshotLocked()
		}
		if a.idle == nil {
			// Nothing is in flight, the file is durable.
			next := *a.st
			next.Paused = true
			if err := writeState(a.statePath, &next); err != nil {
				a.mu.Unlock()
				return err
			}
			a.st.Paused = true
			a.paused = true
			if a.resume == nil {
				a.resume = make(chan struct{})
			}
			err := a.closeFile()
			a.syncStatusLocked()
			a.mu.Unlock()
			if abandoned && done != nil {
				select {
				case <-done:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return err
		}
		idle := a.idle
		a.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Resume opens the file of the backup database again.
//
// The applier checks that the file belongs to the backup: the generation of
// the stream it is part of and the size of the file have to match the state
// of the backup. A business program that still holds the backup database
// leaves a journal behind, the resume refuses to continue then.
//
// The state of the backup is cleared before the file is opened: a backup
// that is killed in between opens the database again after a restart.
func (a *applier) Resume(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file == nil {
		if a.st.Phase != PhaseReady || a.needsSnapshot || a.st.NeedsSnapshot {
			// The backup has no baseline any more: the stream of the source
			// moved on, or the pending baseline was abandoned when the
			// backup was paused. The pause ends and the backup asks for a
			// new baseline.
			a.contentNeedsSnapshotLocked()
			if err := a.endPause(); err != nil {
				return err
			}
			return ErrSnapshotRequired
		}
		if a.epoch != 0 && a.st.Epoch != a.epoch {
			// The stream of the source is not the stream of the backup: the
			// database of the backup belongs to a stream that does not
			// exist any more. The pause ends and the backup asks for a
			// new baseline.
			a.contentNeedsSnapshotLocked()
			if err := a.endPause(); err != nil {
				return err
			}
			return ErrSnapshotRequired
		}
		if err := a.check(); err != nil {
			return err
		}
		next := *a.st
		next.Paused = false
		if err := writeState(a.statePath, &next); err != nil {
			return err
		}
		a.st.Paused = false
		f, err := os.OpenFile(a.dbPath, os.O_RDWR, 0o644)
		if err != nil {
			return fmt.Errorf("backup: open the backup database: %w", err)
		}
		a.file = f
	}
	if a.paused {
		a.paused = false
		close(a.resume)
		a.resume = nil
	}
	a.syncStatusLocked()
	return nil
}

// abortSession ends the session of the protocol because the applier needs a
// new baseline. The protocol reports the end of the session with
// ErrResyncRequired and the peer retries for a snapshot.
func (a *applier) abortSession() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closeAbortLocked()
}

// endPause ends the pause of the applier.
//
// The state that says that the backup is paused is cleared, the backup asks
// for a new baseline when it connects.
//
// The caller holds the lock of the applier.
func (a *applier) endPause() error {
	next := *a.st
	next.Paused = false
	if err := writeState(a.statePath, &next); err != nil {
		return err
	}
	a.st.Paused = false
	if a.paused {
		a.paused = false
		close(a.resume)
		a.resume = nil
	}
	return nil
}

// expectEpoch tells the applier the generation of the stream the source is
// part of.
//
// The applier refuses to open the database of the backup when the backup
// belongs to another generation of the stream.
func (a *applier) expectEpoch(epoch uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.epoch = epoch
}

// closeFile closes the file of the backup database.
//
// The caller holds the lock of the applier.
func (a *applier) closeFile() error {
	if a.file == nil {
		return nil
	}
	err := a.file.Close()
	a.file = nil
	if err != nil {
		return fmt.Errorf("backup: close the backup database: %w", err)
	}
	return nil
}

// requireSnapshot tells the applier that its baseline is not valid any more.
//
// The stream of the source is not continuous any more, only a new snapshot
// brings the backup back. A pending baseline is abandoned.
func (a *applier) requireSnapshot() {
	a.mu.Lock()
	changed := a.st.Pending != nil
	if changed {
		a.abandonPendingLocked(false, true)
	}
	if !a.needsSnapshot || !a.st.NeedsSnapshot {
		a.contentNeedsSnapshotLocked()
		changed = true
	}
	if changed {
		_ = writeState(a.statePath, a.st)
	}
	a.closeAbortLocked()
	a.syncStatusLocked()
	a.mu.Unlock()
}

// takeAbortError returns the failure that ended the pending baseline, if
// any. The failure is reported once.
func (a *applier) takeAbortError() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.abortErr
	a.abortErr = nil
	return err
}

// checkSize checks that the file of the backup database holds the pages the
// header of the database names.
func checkSize(f *os.File, pageSize uint32) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("backup: stat the backup database: %w", err)
	}
	if pageSize == 0 {
		return nil
	}
	if info.Size()%int64(pageSize) != 0 {
		return fmt.Errorf("backup: the backup database is %d bytes long, the page size is %d", info.Size(), pageSize)
	}
	var head [headerSize]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return fmt.Errorf("backup: read the header of the backup database: %w", err)
	}
	pages := binary.BigEndian.Uint32(head[headerPageCount : headerPageCount+4])
	if uint64(pages) != uint64(info.Size()/int64(pageSize)) {
		return fmt.Errorf("backup: the header names %d pages, the file holds %d", pages, info.Size()/int64(pageSize))
	}
	return nil
}
