package backup

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// ResumeSnapshot returns the partial snapshot of the backup.
func (a *applier) ResumeSnapshot() (protocol.SnapshotResume, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.installer.ResumeSnapshot()
}

// BeginSnapshot starts or continues the installation of a snapshot.
//
// The bytes of the snapshot are written into a temporary file next to the
// backup database. The file replaces the backup database when the snapshot
// is promoted.
func (a *applier) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.st.Pending != nil {
		return nil, errors.New("backup: a baseline is already pending")
	}
	return a.installer.BeginSnapshot(ctx, meta, lanes)
}

// DiscardSnapshot removes the partial snapshot of the backup.
func (a *applier) DiscardSnapshot() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.installer.DiscardSnapshot()
}

// CommitSnapshot finishes the installation of a snapshot synchronously.
//
// The full mode and the direct callers install the snapshot at once. The
// incremental mode seals the snapshot and finishes it in the background, see
// SealSnapshot.
//
// The file of the snapshot is checked against the manifest: the size and the
// checksum have to match. The file is checked for its integrity when the
// backup asks for it. The state of the backup is written before the file
// replaces the backup database and after it, so that a backup that was
// killed during the installation knows what it holds.
func (a *applier) CommitSnapshot(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.paused {
		// The business reads the backup database, it may not be replaced
		// under its feet.
		a.installer.Abort()
		return errors.New("backup: the backup is paused, the snapshot is not installed")
	}
	if a.installer != nil {
		if err := a.installer.CommitSnapshot(ctx); err != nil {
			return err
		}
	}
	a.applied = a.st.AppliedSeq
	a.pending = a.st.AppliedSeq
	a.needsSnapshot = false
	a.st.NeedsSnapshot = false
	a.st.Pending = nil
	if err := writeState(a.statePath, a.st); err != nil {
		return err
	}
	a.dirty = false
	if a.idle != nil {
		close(a.idle)
		a.idle = nil
	}
	a.statMu.Lock()
	a.status.snapshotAt = time.Now()
	a.status.snapshotSize = int64(a.st.SnapshotBytes)
	a.status.snapshots++
	a.status.verifyError = ""
	a.statMu.Unlock()
	a.syncStatusLocked()
	// The backup holds a new baseline: the failure of the old one is over.
	if a.onInstalled != nil {
		a.onInstalled()
	}

	f, err := os.OpenFile(a.dbPath, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("backup: open the backup database: %w", err)
	}
	a.file = f
	return nil
}

// prepareSnapshot brings the file of the snapshot into the shape the backup
// database needs.
//
// The pages of the primary database carry the flags of the write-ahead log.
// The backup database is a plain database with a rollback journal: it leaves
// no -wal and no -shm file behind and a reader of the backup does not
// interfere with the writes of the relay. The size of the database in the
// header has to match the size of the file.
func (a *applier) prepareSnapshot(f *os.File, meta protocol.SnapshotMeta) error {
	pages := uint32(meta.Bytes / uint64(meta.PageSize))
	return normalizeHeader(f, pages)
}

// normalizeHeader rewrites the header of page 1 of the backup database.
//
// The pages of the primary database carry the flags of the write-ahead log.
// The backup database is a plain database with a rollback journal: it leaves
// no -wal and no -shm file behind and a reader of the backup does not
// interfere with the writes of the relay. The size of the database in the
// header has to match the size of the file.
func normalizeHeader(f *os.File, pages uint32) error {
	var head [headerSize]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return fmt.Errorf("backup: read the header of the backup database: %w", err)
	}
	head[headerWriteVersion] = 1
	head[headerReadVersion] = 1
	binary.BigEndian.PutUint32(head[headerPageCount:headerPageCount+4], pages)
	// The size of the database in the header is only read when the change
	// counter and the number that tells it is valid are the same.
	binary.BigEndian.PutUint32(head[headerVersionValidFor:headerVersionValidFor+4],
		binary.BigEndian.Uint32(head[headerChangeCounter:headerChangeCounter+4]))
	if _, err := f.WriteAt(head[:], 0); err != nil {
		return fmt.Errorf("backup: write the header of the backup database: %w", err)
	}
	return nil
}
