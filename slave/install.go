package slave

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// The offsets of the header of page 1 of a SQLite database.
const (
	// headerWriteVersion is the offset of the write version of the file.
	headerWriteVersion = 18
	// headerReadVersion is the offset of the read version of the file.
	headerReadVersion = 19
	// headerSize is the size of the header of page 1.
	headerSize = 100
)

// ResumeSnapshot returns the partial snapshot of the replica.
func (a *applier) ResumeSnapshot() (protocol.SnapshotResume, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.installer.ResumeSnapshot()
}

// BeginSnapshot starts or continues the installation of a snapshot.
//
// The bytes of the snapshot are written into a temporary file next to the
// replica database. The file replaces the replica database when the
// snapshot is committed.
func (a *applier) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.installer.BeginSnapshot(ctx, meta, lanes)
}

// DiscardSnapshot removes the partial snapshot of the replica.
func (a *applier) DiscardSnapshot() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.installer.DiscardSnapshot()
}

// CommitSnapshot finishes the installation of a snapshot.
//
// The file of the snapshot replaces the replica database and the replica
// opens its log and its connection again. The state of the replica is
// written before the file replaces the database and after it, so that a
// replica that was killed during the installation knows what it holds.
func (a *applier) CommitSnapshot(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.installer.CommitSnapshot(ctx); err != nil {
		return err
	}
	a.applied = a.st.AppliedSeq
	a.pending = a.st.AppliedSeq
	a.needsSnapshot = false
	a.snapshotAt = time.Now()
	a.snapshotBytes = int64(a.st.SnapshotBytes)
	a.snapshots++
	a.dirty = false
	// The replica holds a new baseline: the failure of the old one is over.
	if a.onInstalled != nil {
		a.onInstalled()
	}

	if err := a.openLog(); err != nil {
		return err
	}
	return a.openDB()
}

// prepareSnapshot checks that the snapshot is a database in the write-ahead
// log mode.
//
// The replica has to stay in that mode: SQLite only reads the log next to
// the database when the header of the database says so.
func (a *applier) prepareSnapshot(f *os.File, meta protocol.SnapshotMeta) error {
	var head [headerSize]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return fmt.Errorf("slave: read the header of the snapshot: %w", err)
	}
	if head[headerWriteVersion] != 2 || head[headerReadVersion] != 2 {
		return fmt.Errorf("%w: the header of the snapshot names the versions %d and %d", ErrNotWALMode, head[headerWriteVersion], head[headerReadVersion])
	}
	return nil
}

// cleanup removes the files that belong to the replica next to it.
//
// The log and the shared memory of the generation that is replaced would be
// read with the database of the new baseline.
func (a *applier) cleanup() error {
	if err := a.closeDB(); err != nil {
		return err
	}
	if err := a.closeLog(); err != nil {
		return err
	}
	for _, path := range []string{a.walPath, a.shmPath} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("slave: remove %s: %w", path, err)
		}
	}
	return nil
}

// The offset of the change counter of page one of a SQLite database.
const headerChangeCounter = 24

// changeCounter returns the change counter of page one of a database file.
//
// The counter grows with every write transaction of the database. A database
// that does not exist has the counter zero.
func changeCounter(path string) (uint32, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("slave: open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	var head [headerChangeCounter + 4]byte
	if _, err := io.ReadFull(f, head[:]); err != nil {
		return 0, fmt.Errorf("slave: read the header of %s: %w", path, err)
	}
	return binary.BigEndian.Uint32(head[headerChangeCounter:]), nil
}
