package slave

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// Errors of the package.
var (
	// ErrSnapshotRequired reports that the replica has no baseline and that
	// it needs a snapshot of the primary database.
	ErrSnapshotRequired = relay.ErrSnapshotRequired
	// ErrClosed reports that the log of the replica is closed.
	ErrClosed = errors.New("slave: the log of the replica is closed")
	// ErrPageSize reports that the pages of a transaction do not fit the
	// replica database.
	ErrPageSize = errors.New("slave: the page size does not fit the replica database")
	// ErrNotWALMode reports that the replica database is not in the
	// write-ahead log mode.
	ErrNotWALMode = errors.New("slave: the replica database is not in the write-ahead log mode")
	// ErrForeignWrite reports that the replica database was written by
	// another process. The replica may only be opened read-only.
	ErrForeignWrite = errors.New("slave: the replica database was written by another process")
	// ErrForeignLog reports that the log of the replica was written by
	// another process. The replica may only be opened read-only.
	ErrForeignLog = errors.New("slave: the log of the replica was written by another process")
)

// applier applies the increments of the stream to the replica database.
//
// The replica is a SQLite database in the write-ahead log mode. The applier
// writes the pages of the transactions of the stream into the log next to
// it. The business reads the replica while the applier writes to it: SQLite
// reads a transaction of the log as a whole, a reader never sees half a
// transaction.
//
// The applier holds no connection to the replica while it writes the log:
// it writes the frames itself. It opens a connection when it checkpoints
// the log, the connection creates the shared memory file of the replica
// and builds the index of the log.
type applier struct {
	dir       string
	dbPath    string
	walPath   string
	shmPath   string
	statePath string

	// mu guards the state of the applier.
	mu sync.Mutex

	// st is the state of the replica.
	st *state
	// installer installs the baseline of the replica.
	installer *relay.Installer

	// file is the file of the log of the replica.
	file *os.File
	// writer appends the frames to the log.
	writer *wal.Writer
	// salt1 and salt2 identify the generation of the log the writer writes
	// to.
	salt1 uint32
	salt2 uint32

	// db is the connection to the replica. It runs the checkpoints.
	db *db
	// checkpointBytes is the size the log of the replica may grow to before
	// the applier checkpoints it.
	checkpointBytes int64
	// counter is the change counter of page one of the database file as the
	// applier saw it the last time.
	counter uint32

	// applied is the sequence number that is applied and persisted.
	applied uint64
	// pending is the sequence number of the last applied transaction. It
	// is persisted with the next flush.
	pending uint64
	// dirty reports that frames were written that are not durable yet.
	dirty bool
	// needsSnapshot reports that the replica needs a new baseline.
	needsSnapshot bool
	// snapshotAt is the time of the last snapshot that was installed.
	snapshotAt time.Time
	// snapshotBytes is the size of the last snapshot that was installed.
	snapshotBytes int64
	// snapshots is the number of the snapshots that were installed.
	snapshots int
	// applyErrors is the number of the transactions that could not be
	// applied.
	applyErrors uint64
	// checkpoints is the number of the checkpoints that were run.
	checkpoints uint64
	// checkpointBusy is the number of the checkpoints that were busy: a
	// reader of the replica held the log from being emptied.
	checkpointBusy uint64
	// onInstalled is called when a snapshot was installed. It is nil when
	// the peer does not watch the baseline.
	onInstalled func()
}

// Apply applies a transaction of the stream.
//
// The pages of the transaction are written into the log of the replica. The
// last frame of the transaction is the commit frame: it names the number of
// pages the database has after the commit.
//
// The transaction is durable when the applier is flushed, the protocol
// flushes it at the boundary of a segment.
func (a *applier) Apply(ctx context.Context, tx segment.Tx) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.applyTx(tx)
	if err != nil {
		a.applyErrors++
	}
	return err
}

// applyTx writes the pages of a transaction into the log of the replica.
//
// The caller holds the lock of the applier.
func (a *applier) applyTx(tx segment.Tx) error {
	if a.writer == nil {
		return ErrClosed
	}
	if len(tx.Pages) == 0 {
		return fmt.Errorf("slave: the transaction %d holds no page", tx.Seq)
	}
	size := uint32(len(tx.Pages[0].Data))
	if a.st.PageSize == 0 {
		a.st.PageSize = size
	}
	if a.st.PageSize != size {
		return fmt.Errorf("%w: the pages of the transaction are %d bytes long, the replica holds pages of %d bytes", ErrPageSize, size, a.st.PageSize)
	}
	if tx.CommitPages == 0 {
		return fmt.Errorf("slave: the transaction %d holds no page count", tx.Seq)
	}
	if err := a.continueLog(); err != nil {
		return err
	}
	for i, p := range tx.Pages {
		if uint32(len(p.Data)) != size {
			return fmt.Errorf("%w: the page %d holds %d bytes, the page size is %d", ErrPageSize, p.Pgno, len(p.Data), size)
		}
		if p.Pgno == 0 || p.Pgno > tx.CommitPages {
			return fmt.Errorf("slave: the transaction %d holds the page %d, the database has %d pages", tx.Seq, p.Pgno, tx.CommitPages)
		}
		// The last frame of the transaction is the commit frame.
		commit := uint32(0)
		if i == len(tx.Pages)-1 {
			commit = tx.CommitPages
		}
		if err := a.writer.WriteFrame(p.Pgno, p.Data, commit); err != nil {
			// The writer keeps the failure of a write. The log is opened
			// again so that the next transaction can be written: the
			// transaction that failed is applied again after the restart.
			_ = a.openLog()
			return fmt.Errorf("slave: write the frame of the page %d: %w", p.Pgno, err)
		}
	}
	a.pending = tx.Seq
	a.dirty = true
	return nil
}

// Flush makes the applied transactions durable.
//
// The log of the replica is synced and the applied sequence number is
// written to the state file. The state file is the memory of the replica: a
// transaction that is not persisted is applied again after a restart.
//
// The log is checkpointed when it grew past the threshold. The checkpoint
// does not block: a reader that holds the replica keeps the log from being
// emptied and the applier reports that.
func (a *applier) Flush(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.dirty {
		return nil
	}
	// The applier is the only writer of the replica.
	if err := a.checkCounter(); err != nil {
		return err
	}
	// The log is durable before the state that names the sequence number:
	// the acknowledgement of the protocol means that both of them are on
	// the disk.
	if a.file != nil {
		if err := a.file.Sync(); err != nil {
			return fmt.Errorf("slave: sync the log of the replica: %w", err)
		}
	}
	// The index of the log does not know the frames that were written. It
	// is invalidated before the state is written: a relay that dies in
	// between applies the transaction again and the frames are in the log
	// either way.
	if err := a.invalidateIndex(); err != nil {
		return err
	}
	a.st.AppliedSeq = a.pending
	a.st.WALSalt1 = a.salt1
	a.st.WALSalt2 = a.salt2
	if err := relay.WriteState(a.statePath, a.st); err != nil {
		return err
	}
	a.applied = a.pending
	a.dirty = false
	return a.checkpoint()
}

// AppliedSeq returns the sequence number the replica applied and persisted.
func (a *applier) AppliedSeq(ctx context.Context) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.applied, nil
}

// Epoch returns the generation of the stream the replica is part of.
func (a *applier) Epoch() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.st.Epoch
}

// NeedsSnapshot reports whether the replica needs a baseline.
func (a *applier) NeedsSnapshot() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.needsSnapshot || a.st.Phase != relay.PhaseReady
}

// requireSnapshot tells the applier that its baseline is not valid any more.
//
// The stream of the source is not continuous any more, only a new snapshot
// brings the replica back.
func (a *applier) requireSnapshot() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.needsSnapshot = true
}

// snapshotStats returns the time, the size and the number of the snapshots
// that were installed.
func (a *applier) snapshotStats() (time.Time, int64, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snapshotAt, a.snapshotBytes, a.snapshots
}

// applyErrorCount returns the number of the transactions that could not be
// applied.
func (a *applier) applyErrorCount() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.applyErrors
}

// checkpointStats returns the number of the checkpoints that were run and
// the number of the checkpoints that were busy.
func (a *applier) checkpointStats() (uint64, uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.checkpoints, a.checkpointBusy
}

// logSize returns the size of the log of the replica.
func (a *applier) logSize() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.logSizeLocked()
}

// logSizeLocked returns the size of the log of the replica.
//
// The caller holds the lock of the applier.
func (a *applier) logSizeLocked() int64 {
	info, err := os.Stat(a.walPath)
	if err != nil {
		return 0
	}
	return info.Size()
}

// continueLog makes sure that the writer appends to the log that is on the
// disk.
//
// A checkpoint that empties the log writes a new header with a new salt. The
// applier opens the log again after its own checkpoint, the writer follows
// the log on the disk.
//
// A log of another generation is the log of another writer: the applier is
// the only writer of the replica.
func (a *applier) continueLog() error {
	hdr, err := wal.ReadHeader(a.walPath)
	if err != nil {
		if !errors.Is(err, wal.ErrNoWAL) {
			return fmt.Errorf("slave: read the header of the log of the replica: %w", err)
		}
		// The log is gone, a new generation starts.
		return a.openLog()
	}
	if hdr.Salt1 == a.salt1 && hdr.Salt2 == a.salt2 {
		return nil
	}
	return fmt.Errorf("%w: the log of the replica holds the generation %d and %d, the applier writes the generation %d and %d",
		ErrForeignLog, hdr.Salt1, hdr.Salt2, a.salt1, a.salt2)
}

// checkGeneration checks that the log on the disk is the log that the state
// names.
//
// The applier is the only writer of the replica. The state names the
// generation of the log that the applier wrote: a log that holds the frames
// of another generation does not belong to the replica.
//
// The caller holds the lock of the applier.
func (a *applier) checkGeneration() error {
	if a.st.WALSalt1 == 0 && a.st.WALSalt2 == 0 {
		// The applier never flushed, the log holds the frames of the
		// transactions that were applied before the restart.
		return nil
	}
	info, err := os.Stat(a.walPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("slave: stat the log of the replica: %w", err)
	}
	if info.Size() <= wal.HeaderSize {
		// The log holds no frame, a new generation starts.
		return nil
	}
	hdr, err := wal.ReadHeader(a.walPath)
	if err != nil {
		return fmt.Errorf("slave: read the header of the log of the replica: %w", err)
	}
	if hdr.Salt1 != a.st.WALSalt1 || hdr.Salt2 != a.st.WALSalt2 {
		return fmt.Errorf("%w: the log of the replica holds the generation %d and %d, the state names %d and %d",
			ErrForeignLog, hdr.Salt1, hdr.Salt2, a.st.WALSalt1, a.st.WALSalt2)
	}
	return nil
}

// openLog opens the log of the replica and prepares the writer that appends
// to it.
//
// The log of a generation that is not the one the state names is continued
// as it is: the frames that are in it are the frames of the transactions
// that were applied before the restart.
//
// The caller holds the lock of the applier.
func (a *applier) openLog() error {
	// The failure of the close does not matter: the log is opened again
	// and the writer continues at the end of the last valid frame.
	_ = a.closeLog()
	f, err := os.OpenFile(a.walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("slave: open the log of the replica: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("slave: stat the log of the replica: %w", err)
	}
	var w *wal.Writer
	if info.Size() < wal.HeaderSize {
		w, err = wal.NewWriter(f, a.st.PageSize)
	} else {
		w, err = wal.OpenWriter(f, f, info.Size(), a.st.PageSize)
	}
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("slave: open the log of the replica: %w", err)
	}
	hdr, err := wal.ReadHeader(a.walPath)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("slave: read the header of the log of the replica: %w", err)
	}
	a.file = f
	a.writer = w
	a.salt1 = hdr.Salt1
	a.salt2 = hdr.Salt2
	return nil
}

// openDB opens the connection to the replica.
//
// The connection creates the shared memory file of the replica and it builds
// the index of the log.
//
// The caller holds the lock of the applier.
func (a *applier) openDB() error {
	d, err := openDB(a.dbPath)
	if err != nil {
		return err
	}
	a.db = d
	counter, err := changeCounter(a.dbPath)
	if err != nil {
		return err
	}
	a.counter = counter
	return nil
}

// checkCounter checks that nobody else wrote the database of the replica.
//
// The applier is the only writer of the replica: the change counter of page
// one of the database file grows with every write transaction. A counter
// that grew since the applier looked at it the last time means that
// another process wrote the database behind the back of the relay.
//
// The caller holds the lock of the applier.
func (a *applier) checkCounter() error {
	counter, err := changeCounter(a.dbPath)
	if err != nil {
		return err
	}
	if counter != a.counter {
		return fmt.Errorf("%w: the change counter grew from %d to %d", ErrForeignWrite, a.counter, counter)
	}
	return nil
}

// closeDB closes the connection to the replica.
//
// The caller holds the lock of the applier.
func (a *applier) closeDB() error {
	if a.db == nil {
		return nil
	}
	err := a.db.close()
	a.db = nil
	if err != nil {
		return fmt.Errorf("slave: close the replica: %w", err)
	}
	return nil
}

// closeLog closes the log of the replica.
//
// The caller holds the lock of the applier.
func (a *applier) closeLog() error {
	if a.file == nil {
		a.writer = nil
		return nil
	}
	err := a.file.Close()
	a.file = nil
	a.writer = nil
	if err != nil {
		return fmt.Errorf("slave: close the log of the replica: %w", err)
	}
	return nil
}

// checkpoint copies the frames of the log into the database of the replica.
//
// The replica has no writer of its own, SQLite never checkpoints the log on
// its own: the log would grow for ever. The applier does it when the log
// grew past the threshold.
//
// The checkpoint does not block. A reader that holds the replica keeps the
// log from being emptied, the applier reports that and the log grows until
// the reader is done.
//
// The caller holds the lock of the applier.
func (a *applier) checkpoint() error {
	if a.db == nil {
		return nil
	}
	if a.logSizeLocked() <= a.checkpointBytes {
		return nil
	}
	busy, _, _, err := a.db.checkpoint()
	if err != nil {
		return fmt.Errorf("slave: checkpoint the replica: %w", err)
	}
	a.checkpoints++
	if busy {
		// A reader of the replica holds the log. The log grows until the
		// reader is done.
		a.checkpointBusy++
		return nil
	}
	// The checkpoint emptied the log, the writer has to follow it.
	if err := a.openLog(); err != nil {
		return err
	}
	// The checkpoint wrote the database of the replica, the change counter
	// of page one grew.
	counter, err := changeCounter(a.dbPath)
	if err != nil {
		return err
	}
	a.counter = counter
	// The log is a new generation now, the state names it.
	a.st.WALSalt1 = a.salt1
	a.st.WALSalt2 = a.salt2
	return relay.WriteState(a.statePath, a.st)
}
