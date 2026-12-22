package driver

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
)

// errWALResetDuringMark reports that the WAL was reset while the read mark of
// a snapshot was taken.
//
// The mark belongs to one generation of the log: a snapshot that took its mark
// across the reset of the log is taken again.
var errWALResetDuringMark = errors.New("driver: the WAL was reset while the read mark was taken")

// Snapshot is a consistent copy of the database at a given capture position.
type Snapshot struct {
	// Path is the file the snapshot was written to.
	Path string
	// Bytes is the size of the file.
	Bytes int64
	// Pos is the capture position the snapshot is bound to. The increments
	// that follow this position bring the database up to date.
	//
	// The position is the zero position when the snapshot is not bound to
	// a generation of the write-ahead log: the file of the database holds
	// every committed change and the stream of the segments ends at the
	// baseline of the snapshot.
	Pos Position
}

// baseline describes the state of the database file at a point in time.
type baseline struct {
	// changeCounter is the change counter of page 1.
	changeCounter uint32
	// size is the size of the file.
	size int64
	// modTime is the modification time of the file.
	modTime time.Time
}

// snapshotMode says what a copy of the database does to the capture cursor of
// the driver.
type snapshotMode int

const (
	// snapshotCursor takes a copy that moves the capture cursor to its
	// boundary: the increments that follow the boundary are handed out by
	// the driver.
	snapshotCursor snapshotMode = iota
	// snapshotAnchor takes the anchor of the chain: the copy moves the
	// capture cursor to its boundary and opens the capture.
	snapshotAnchor
	// snapshotCopy takes a copy for a peer that does not consume the chain:
	// the capture cursor stays where it is.
	snapshotCopy
)

// Snapshot writes a consistent copy of the database to dst.
//
// The snapshot is the state of the database at the capture position it
// returns. The increments that follow that position bring the database up to
// date without a gap and without a repeat.
//
// The snapshot does not block the business writes. It copies the database
// file and overlays the frames of the WAL that are not in the file yet.
func (d *Driver) Snapshot(ctx context.Context, dst string) (*Snapshot, error) {
	return d.snapshot(ctx, dst, snapshotCursor)
}

// Anchor writes a consistent copy of the database to dst and opens the
// capture.
//
// The anchor is the baseline of the chain: the capture continues after the
// boundary of the copy. The capture opens in the same critical section that
// fixes the capture cursor: the frames that were committed after the boundary
// stay in the log until the capture took them.
//
// A driver that does not capture opens the capture: the chain has no
// baseline and the frames of the log are of no use to anybody until the
// anchor establishes a new boundary.
func (d *Driver) Anchor(ctx context.Context, dst string) (*Snapshot, error) {
	capturing := d.Capturing()
	before := d.captureStateOf()
	snap, err := d.snapshot(ctx, dst, snapshotAnchor)
	if err == nil {
		return snap, nil
	}
	if !capturing {
		// The anchor opened the capture and the anchor did not come out:
		// the capture is closed again.
		d.StopCapture()
		return nil, err
	}
	// The capture was open before the anchor: the cursor of the anchor is
	// given back. The increments between the old cursor and the boundary of
	// the anchor are captured again.
	d.restoreCaptureState(before)
	return nil, err
}

// Copy writes a consistent copy of the database to dst.
//
// The copy is the database as it is now: it does not move the capture cursor
// of the driver and it does not touch the boundary of the log. A peer that
// only wants a copy of the database does not consume the chain: the copy is
// not the anchor of the chain.
//
// The consistency of the copy is the one of a snapshot: the copy holds the
// state of the database at the position it returns.
func (d *Driver) Copy(ctx context.Context, dst string) (*Snapshot, error) {
	return d.snapshot(ctx, dst, snapshotCopy)
}

// snapshot writes a consistent copy of the database to dst.
//
// The mode says what the copy does to the capture cursor of the driver.
func (d *Driver) snapshot(ctx context.Context, dst string, mode snapshotMode) (*Snapshot, error) {
	var err error
	for attempt := 0; attempt < d.cfg.SnapshotRetries; attempt++ {
		var snap *Snapshot
		snap, err = d.snapshotOnce(ctx, dst, mode)
		if err == nil {
			return snap, nil
		}
		d.recordSnapshotError(err)
	}
	return nil, fmt.Errorf("driver: snapshot failed after %d attempts: %w", d.cfg.SnapshotRetries, err)
}

// snapshotOnce assembles a single snapshot.
//
// The integrity check reads the copy only: it runs after the read mark of the
// snapshot is given back.
func (d *Driver) snapshotOnce(ctx context.Context, dst string, mode snapshotMode) (*Snapshot, error) {
	snap, err := d.copyOnce(ctx, dst, mode)
	if err != nil {
		return nil, err
	}
	// The snapshot has to be a valid database. The check reads the copy
	// only.
	if err := checkIntegrity(dst); err != nil {
		return nil, err
	}
	return snap, nil
}

// snapshotMark is the read mark that pins the boundary of a snapshot.
//
// The mark is a read transaction on a connection of its own: the checkpoint
// manager releases the pin it holds and takes it again, the mark of a
// snapshot may not be given back while the copy runs.
type snapshotMark struct {
	// conn is the connection the read transaction runs on.
	conn *sql.Conn
	// tx is the read transaction that holds the mark.
	tx *sql.Tx
	// cancel ends the context of the read transaction.
	cancel context.CancelFunc
	// frames is the number of frames the log held when the mark was taken.
	frames int
	// backfill is the number of frames SQLite had written back into the
	// database file when the mark was taken.
	backfill int
	// backfillAfter is the number of frames SQLite had written back into the
	// database file after the mark was taken.
	backfillAfter int
	// frozen reports that the log was written back entirely when the mark
	// was taken: the reader ignores the log and the database file stands
	// still while the mark is held.
	frozen bool
	// salt1 and salt2 identify the generation of the log.
	salt1 uint32
	salt2 uint32
	// seq is the checkpoint sequence number of the generation.
	seq uint32
}

// acquireMark takes the read mark that pins the boundary of a snapshot.
//
// The mark is taken under the lock of the checkpoint manager: the driver does
// not write the log back while the mark is taken.
//
// The read mark of the transaction is the number of frames the log held when
// the mark was taken. A checkpoint writes the frames of the log back only up
// to the read mark of a reader, so the database file cannot hold a change
// that was committed after the boundary of the snapshot.
func (d *Driver) acquireMark(ctx context.Context) (*snapshotMark, error) {
	// The connection is taken before the lock of the checkpoint manager: a
	// snapshot that waits for a connection may not hold the manager still.
	conn, err := d.snapDB.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("driver: take the read mark: %w", err)
	}
	mark, err := d.markOn(ctx, conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return mark, nil
}

// walGeneration names the generation of the log that is on the disk.
//
// The log that does not exist belongs to no generation.
type walGeneration struct {
	// present reports that the log has a header on the disk.
	present bool
	// salt1 and salt2 identify the generation.
	salt1 uint32
	salt2 uint32
	// seq is the checkpoint sequence number of the generation.
	seq uint32
}

// sameGeneration reports whether two generations of the log are the same.
func (g walGeneration) sameGeneration(o walGeneration) bool {
	return g.present == o.present && g.salt1 == o.salt1 && g.salt2 == o.salt2
}

// readWALGeneration reads the generation of the log that is on the disk.
//
// The header of the log names its generation. A log that does not exist has
// no header and belongs to no generation.
func (d *Driver) readWALGeneration() (walGeneration, error) {
	hdr, err := wal.ReadHeader(d.walPath)
	if err != nil {
		if errors.Is(err, wal.ErrNoWAL) {
			return walGeneration{}, nil
		}
		return walGeneration{}, fmt.Errorf("driver: read the header of the WAL: %w", err)
	}
	return walGeneration{present: true, salt1: hdr.Salt1, salt2: hdr.Salt2, seq: hdr.CheckpointSeq}, nil
}

// markOn takes the read mark of a snapshot on the given connection.
//
// The mark belongs to one generation of the log: the header of the log is read
// before the frame counts and after them, and a log that was reset while the
// mark was taken voids the mark. The snapshot is taken again then, the
// consumer does not need a new baseline.
func (d *Driver) markOn(ctx context.Context, conn *sql.Conn) (*snapshotMark, error) {
	d.ckptMu.Lock()
	defer d.ckptMu.Unlock()

	before, err := d.readWALGeneration()
	if err != nil {
		return nil, err
	}

	log, backfill, err := d.walFrames(ctx)
	if err != nil {
		return nil, err
	}
	if log < 0 {
		return nil, errors.New("driver: SQLite could not report the state of the WAL")
	}
	// The read transaction does not belong to the caller: a caller that
	// gives up while the copy runs may not take the read mark back. The
	// copy would be written while the checkpoint writes the log back.
	markCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	tx, err := conn.BeginTx(markCtx, nil)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("driver: start the read mark: %w", err)
	}
	// The read has to touch the database: a connection that reads nothing
	// takes no read mark at all.
	var n int
	if err := tx.QueryRowContext(markCtx, "SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil {
		_ = tx.Rollback()
		cancel()
		return nil, fmt.Errorf("driver: take the read mark: %w", err)
	}
	afterLog, afterBackfill, err := d.walFrames(ctx)
	if err != nil {
		_ = tx.Rollback()
		cancel()
		return nil, err
	}
	// The tests write to the database while the mark is taken.
	d.holdMark()

	after, err := d.readWALGeneration()
	if err != nil {
		_ = tx.Rollback()
		cancel()
		return nil, err
	}
	if !before.sameGeneration(after) {
		// The log was reset while the mark was taken: the mark belongs to
		// no generation of the log.
		_ = tx.Rollback()
		cancel()
		return nil, errWALResetDuringMark
	}
	mark := &snapshotMark{
		conn:          conn,
		tx:            tx,
		cancel:        cancel,
		frames:        log,
		backfill:      backfill,
		backfillAfter: afterBackfill,
	}
	// The log stands still when it was written back entirely when the mark
	// was taken: the reader ignores the log and the database file is frozen
	// while the mark is held.
	//
	// The state of the log has to be the same on both sides of the mark,
	// otherwise the mark belongs to no state at all and the snapshot takes
	// the frames of the log.
	mark.frozen = log == afterLog && backfill == afterBackfill && backfill == log
	mark.salt1, mark.salt2, mark.seq = after.salt1, after.salt2, after.seq
	d.marks.Add(1)
	return mark, nil
}

// releaseMark gives the read mark of a snapshot back.
//
// The mark is a counter of its own: the copy does not wait for the
// checkpoint manager, which may be in the middle of a reclaim.
func (d *Driver) releaseMark(mark *snapshotMark) {
	if mark == nil {
		return
	}
	_ = mark.tx.Rollback()
	mark.cancel()
	_ = mark.conn.Close()
	d.marks.Add(-1)
}

// copyOnce copies the database file and overlays the pages of the log.
//
// The read mark of the snapshot pins the boundary of the copy: a checkpoint
// writes the frames of the log back only up to the mark, so the database file
// cannot hold a change that was committed after the boundary. The copy runs
// while the mark is held, the anchor opens the capture before the mark is
// given back.
func (d *Driver) copyOnce(ctx context.Context, dst string, mode snapshotMode) (*Snapshot, error) {
	mark, err := d.acquireMark(ctx)
	if err != nil {
		return nil, err
	}
	defer d.releaseMark(mark)

	reader, err := wal.Open(d.walPath)
	if err != nil {
		if !errors.Is(err, wal.ErrNoWAL) {
			return nil, fmt.Errorf("driver: open WAL: %w", err)
		}
		// The log holds no frame: the database file holds every change
		// that was committed. The snapshot is the file alone.
		return d.copyOfFile(dst, mode)
	}
	defer func() { _ = reader.Close() }()

	if mark.frozen {
		// The log was written back entirely when the mark was taken: the
		// reader ignores the log and the database file stands still while
		// the mark is held. The snapshot is the file alone.
		return d.copyOfFrozenFile(dst, mode, mark)
	}

	// The mark and the reader have to work on the same generation of the
	// log: a reset of the log between them leaves the mark behind.
	if mark.salt1 != reader.Header().Salt1 || mark.salt2 != reader.Header().Salt2 {
		return nil, errWALResetDuringMark
	}

	// The pages of the log that are not in the database file yet. A page
	// that the log wrote more than once keeps its last version.
	index, err := reader.Index(uint64(mark.backfillAfter))
	if err != nil {
		return nil, fmt.Errorf("driver: read WAL: %w", err)
	}
	boundary := index.CommitFrame
	if boundary == 0 {
		return nil, errors.New("driver: the WAL holds no committed frame")
	}
	commitPages := index.CommitPages

	// The boundary has to agree with the frame count SQLite reports. A
	// boundary that is ahead of the frame count means the WAL was reset
	// while it was read.
	if log, err := d.walFrameCount(ctx); err == nil && log > 0 && boundary > uint64(log) {
		return nil, fmt.Errorf("driver: the WAL holds %d committed frames, SQLite reports %d", boundary, log)
	}

	// Copy the database file. The checkpoint may write the file while it is
	// copied: the pages it writes are the pages of the log that are laid
	// over the copy afterwards.
	if err := d.copyDatabase(dst); err != nil {
		return nil, err
	}
	// Lay the pages of the log over the copy and cut it to the size the
	// database has after the commit.
	if err := overlayLog(dst, d.dbPath, d.walPath, index.Pages, commitPages, d.pageSize); err != nil {
		return nil, err
	}

	// The header on disk has to be the one the reader worked with.
	onDisk, err := wal.ReadHeader(d.walPath)
	if err != nil && !errors.Is(err, wal.ErrNoWAL) {
		return nil, err
	}
	if err == nil && (onDisk.Salt1 != reader.Header().Salt1 || onDisk.Salt2 != reader.Header().Salt2) {
		return nil, fmt.Errorf("driver: the WAL was reset while it was read")
	}

	pos := Position{
		Salt1:     reader.Header().Salt1,
		Salt2:     reader.Header().Salt2,
		Frame:     boundary,
		WALOffset: walOffset(boundary, d.pageSize),
	}
	switch mode {
	case snapshotAnchor:
		// The anchor opens the capture in the same critical section that
		// fixes the capture cursor: the frames that were committed after
		// the boundary stay in the log until the capture took them.
		//
		// The cursor is in the generation of the log that was read. The
		// boundary of the generation before it says nothing about the
		// frames of this one.
		d.openCaptureAt(pos, reader.Header().CheckpointSeq, boundary)
	case snapshotCursor:
		d.setCursor(pos, reader.Header().CheckpointSeq)
		d.setWALBoundary(boundary, pos.Salt1, pos.Salt2)
	}

	info, err := os.Stat(dst)
	if err != nil {
		return nil, err
	}
	return &Snapshot{Path: dst, Bytes: info.Size(), Pos: pos}, nil
}

// copyOfFile copies the database file alone.
//
// The write-ahead log holds no frame: every committed change is in the
// database file. The copy is not bound to a generation of the log: the
// stream of the segments ends at the baseline of the copy.
//
// The cursor stands at the boundary already: a log without a frame means
// that every change the driver captured was written back into the file.
func (d *Driver) copyOfFile(dst string, mode snapshotMode) (*Snapshot, error) {
	if err := d.copyVerifiedFile(dst); err != nil {
		return nil, err
	}
	info, err := os.Stat(dst)
	if err != nil {
		return nil, err
	}
	if mode == snapshotAnchor {
		// The anchor opens the capture: the chain continues after the
		// boundary of the copy.
		d.openCapture()
	}
	return &Snapshot{Path: dst, Bytes: info.Size()}, nil
}

// copyOfFrozenFile copies the database file alone.
//
// The log was written back entirely when the read mark was taken: the reader
// ignores the log and the database file stands still while the mark is
// held. The copy is the file alone.
//
// The copy is bound to the generation of the log the mark was taken in: the
// database file holds every change that was committed in it. The frames that
// were committed after the boundary belong to the increments that follow the
// snapshot.
func (d *Driver) copyOfFrozenFile(dst string, mode snapshotMode, mark *snapshotMark) (*Snapshot, error) {
	if err := d.copyVerifiedFile(dst); err != nil {
		return nil, err
	}
	info, err := os.Stat(dst)
	if err != nil {
		return nil, err
	}
	frames := uint64(mark.frames)
	pos := Position{
		Salt1:     mark.salt1,
		Salt2:     mark.salt2,
		Frame:     frames,
		WALOffset: walOffset(frames, d.pageSize),
	}
	switch mode {
	case snapshotAnchor:
		d.openCaptureAt(pos, mark.seq, frames)
	case snapshotCursor:
		d.setCursor(pos, mark.seq)
		d.setWALBoundary(frames, pos.Salt1, pos.Salt2)
	}
	return &Snapshot{Path: dst, Bytes: info.Size(), Pos: pos}, nil
}

// copyVerifiedFile copies the database file to dst.
//
// The copy has to be a file that did not move while it was copied: a
// database that was written in the meantime is torn.
func (d *Driver) copyVerifiedFile(dst string) error {
	d.holdCopy()
	before, err := readBaseline(d.dbPath)
	if err != nil {
		return err
	}
	if err := copyFile(d.dbPath, dst); err != nil {
		return err
	}
	after, err := readBaseline(d.dbPath)
	if err != nil {
		return err
	}
	if before != after {
		return fmt.Errorf("driver: the database file changed while it was copied")
	}
	return nil
}

// copyDatabase copies the database file to dst.
//
// The file may be written while it is copied: the pages the checkpoint writes
// are the pages of the log that are laid over the copy afterwards.
func (d *Driver) copyDatabase(dst string) error {
	d.holdCopy()
	return copyFile(d.dbPath, dst)
}

// holdCopy calls the hook of the driver.
//
// The tests hold the copy of the database file to write to the database while
// it runs.
func (d *Driver) holdCopy() {
	if d.copyHook != nil {
		d.copyHook()
	}
}

// holdMark calls the hook of the driver.
//
// The tests write to the database while the read mark of a snapshot is
// taken.
//
// The hook runs under the lock of the checkpoint manager. A hook that calls
// a method of the driver that takes the lock itself waits for a lock that
// the hook itself holds: it may write to the database through the business
// connections only.
func (d *Driver) holdMark() {
	if d.markHook != nil {
		d.markHook()
	}
}

// recordSnapshotError remembers why a snapshot attempt failed.
func (d *Driver) recordSnapshotError(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastErr = err
}

// readBaseline reads the state of the database file that a copy has to match.
func readBaseline(path string) (baseline, error) {
	info, err := os.Stat(path)
	if err != nil {
		return baseline{}, fmt.Errorf("driver: stat database: %w", err)
	}
	f, err := os.Open(path)
	if err != nil {
		return baseline{}, fmt.Errorf("driver: open database: %w", err)
	}
	defer func() { _ = f.Close() }()
	// The change counter of page 1 sits at offset 24.
	var head [changeCounterOffset + 4]byte
	if _, err := io.ReadFull(f, head[:]); err != nil {
		return baseline{}, fmt.Errorf("driver: read database header: %w", err)
	}
	return baseline{
		changeCounter: binary.BigEndian.Uint32(head[changeCounterOffset:]),
		size:          info.Size(),
		modTime:       info.ModTime(),
	}, nil
}

// copyFile copies a file.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("driver: open %s: %w", src, err)
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(dst)
	if err != nil {
		return fmt.Errorf("driver: create %s: %w", dst, err)
	}
	defer func() { _ = out.Close() }()
	if _, err := io.Copy(out, in); err != nil {
		return fmt.Errorf("driver: copy %s: %w", src, err)
	}
	return out.Sync()
}

// overlayLog writes the pages of the WAL over the copy of the database file
// and cuts the file to the size of the database after the commit.
//
// The pages are read from the log one at a time: the copy does not hold the
// log in memory.
func overlayLog(path, source, walPath string, pages map[uint32]int64, commitPages uint32, pageSize int) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("driver: open snapshot: %w", err)
	}
	defer func() { _ = f.Close() }()

	// The copy can be shorter than the database: the checkpoint may have
	// shrunk the file while it was copied. The pages that are missing are
	// taken from the database file before the log is laid over them.
	if err := fillMissing(f, source, int64(commitPages)*int64(pageSize), pageSize); err != nil {
		return err
	}

	log, err := os.Open(walPath)
	if err != nil {
		return fmt.Errorf("driver: open %s: %w", walPath, err)
	}
	defer func() { _ = log.Close() }()
	buf := make([]byte, pageSize)
	for pgno, offset := range pages {
		if _, err := log.ReadAt(buf, offset); err != nil {
			return fmt.Errorf("driver: read page %d of the WAL: %w", pgno, err)
		}
		if err := writePage(f, pgno, buf, pageSize); err != nil {
			return err
		}
	}
	return trim(f, commitPages, pageSize)
}

// writePage writes a page into the copy of the database file.
func writePage(f *os.File, pgno uint32, data []byte, pageSize int) error {
	offset := int64(pgno-1) * int64(pageSize)
	if _, err := f.WriteAt(data, offset); err != nil {
		return fmt.Errorf("driver: write page %d: %w", pgno, err)
	}
	return nil
}

// trim cuts the copy of the database file to the size the database has after
// the commit.
//
// The copy is not filled: the caller fills the pages the copy is missing
// before it writes the pages of the log over it.
func trim(f *os.File, commitPages uint32, pageSize int) error {
	if err := f.Truncate(int64(commitPages) * int64(pageSize)); err != nil {
		return fmt.Errorf("driver: cut snapshot: %w", err)
	}
	return f.Sync()
}

// fillMissing copies the pages the copy of the database file is missing from
// the database file.
func fillMissing(f *os.File, source string, size int64, pageSize int) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("driver: stat snapshot: %w", err)
	}
	if info.Size() >= size {
		return nil
	}
	return copyMissingPages(f, source, info.Size(), size, pageSize)
}

// copyMissingPages copies the pages the snapshot is missing from the
// database file.
func copyMissingPages(dst *os.File, source string, from, to int64, pageSize int) error {
	src, err := os.Open(source)
	if err != nil {
		return fmt.Errorf("driver: open %s: %w", source, err)
	}
	defer func() { _ = src.Close() }()
	info, err := src.Stat()
	if err != nil {
		return fmt.Errorf("driver: stat %s: %w", source, err)
	}
	if info.Size() <= from {
		// The database file does not hold the pages either, the snapshot
		// gets zeroed pages and the integrity check reports the problem.
		return nil
	}
	buf := make([]byte, pageSize)
	for offset := from; offset < to; offset += int64(pageSize) {
		n, err := src.ReadAt(buf, offset)
		if n == 0 {
			if err != nil {
				return fmt.Errorf("driver: read %s: %w", source, err)
			}
			break
		}
		if _, err := dst.WriteAt(buf[:n], offset); err != nil {
			return fmt.Errorf("driver: write snapshot: %w", err)
		}
	}
	return nil
}

// checkIntegrity verifies that a snapshot is a valid database.
func checkIntegrity(path string) error {
	db, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=5000")
	if err != nil {
		return fmt.Errorf("driver: open snapshot: %w", err)
	}
	defer func() { _ = db.Close() }()
	var result string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&result); err != nil {
		return fmt.Errorf("driver: integrity_check: %w", err)
	}
	if result != "ok" {
		return fmt.Errorf("driver: integrity_check reported %q", result)
	}
	return nil
}
