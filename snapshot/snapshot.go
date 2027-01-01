// Package snapshot produces the snapshots of a primary database.
//
// The source of a relay sends a snapshot to a backup that has no baseline.
// The snapshot is a consistent copy of the primary database and it is bound
// to the sequence number of the last transaction of the stream it holds.
//
// The producer has two lanes. The anchor lane produces the anchor of the
// chain: it suspends the capture of the primary database, it drains the chain
// to the boundary of the anchor and it opens the capture of the driver. The
// copy lane produces a copy of the primary database for a peer that does not
// consume the chain: it does not suspend the capture and it does not touch
// the chain.
package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// snapshotAttempts is the number of times a snapshot is tried before it
// gives up. The write-ahead log may be reset while the snapshot is taken.
const snapshotAttempts = 3

// The offsets of the header of page 1 of a SQLite database.
const (
	// headerPageSize is the offset of the size of the pages of the
	// database.
	headerPageSize = 16
	// headerSize is the size of the header of page 1.
	headerSize = 100
)

// errRetry reports that the snapshot has to be taken again.
var errRetry = errors.New("snapshot: the snapshot has to be taken again")

// errStreamReset reports that the stream of the segments was reset while the
// snapshot was taken.
//
// The snapshot belongs to the stream that is gone: the database it holds is
// not covered by the stream any more.
var errStreamReset = fmt.Errorf("%w: the stream of the segments was reset while the snapshot was taken", errRetry)

// Config configures a producer.
type Config struct {
	// Dir is the directory the snapshots are written into.
	Dir string
	// DatabaseID is the name of the database the snapshots belong to.
	DatabaseID string
	// StreamID is the number of the stream the snapshots belong to.
	StreamID uint64
}

// Capture is the capture of the primary database.
//
// The bootstrap of a snapshot needs the capture to stand still: the snapshot
// and the drain that follows it have to see the same transactions.
type Capture interface {
	// Suspend stops the capture and waits for the work in flight to end.
	// The returned function starts the capture again.
	Suspend(ctx context.Context) (resume func(), err error)
}

// Producer produces the snapshots of a primary database.
//
// The producer keeps two files: the anchor of the chain of the spool and the
// copy of the primary database. The peers that ask for one share the file of
// it. The file is removed when the last reader that holds it is done; the
// readers that hold it open keep reading it.
type Producer struct {
	cfg Config
	drv *driver.Driver
	sp  *spool.Spool
	cap Capture

	// mu serializes the anchors: the capture is suspended while an anchor
	// is taken.
	mu sync.Mutex
	// baseline is the anchor of the chain of the spool.
	baseline *slot

	// copyMu serializes the copies: they do not suspend the capture.
	copyMu sync.Mutex
	// copy is the copy of the primary database that the peers of the full
	// mode share.
	copy *slot
}

// slot is a file of a snapshot that the producer keeps for its readers.
//
// The file belongs to the chain it was produced in: it is of no use any more
// when the chain is reset.
type slot struct {
	// epoch is the generation of the chain the file belongs to.
	epoch uint64
	// path is the file of the snapshot.
	path string
	// meta is the manifest of the snapshot.
	meta protocol.SnapshotMeta
	// readers is the number of the readers that hold the file open.
	readers int
	// release gives the file of the slot back to the producer.
	release func(*slot)
}

// New returns a producer of the snapshots of a primary database.
func New(cfg Config, d *driver.Driver, sp *spool.Spool, cap Capture) (*Producer, error) {
	if cfg.Dir == "" {
		return nil, errors.New("snapshot: the directory of the snapshots is empty")
	}
	if cfg.DatabaseID == "" {
		return nil, errors.New("snapshot: the database ID is empty")
	}
	if d == nil {
		return nil, errors.New("snapshot: the driver is nil")
	}
	if sp == nil {
		return nil, errors.New("snapshot: the spool is nil")
	}
	if cap == nil {
		return nil, errors.New("snapshot: the capture is nil")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("snapshot: create %s: %w", cfg.Dir, err)
	}
	return &Producer{cfg: cfg, drv: d, sp: sp, cap: cap}, nil
}

// Snapshot writes the anchor of the chain of the spool.
//
// The anchor is the state of the database at the boundary it is bound to.
// The chain of the spool is drained to that boundary, so that the increments
// that follow the baseline of the anchor bring the database up to date
// without a gap and without a repeat.
//
// The anchor opens the capture of the driver: the frames that were committed
// after the boundary stay in the log until the capture took them.
//
// The chain holds one anchor: the peers that ask for one share the file of
// it. The file is removed when the chain moves on, when the producer is
// released or when the last reader of it is closed.
func (p *Producer) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.baseline != nil && p.baseline.epoch != p.sp.Epoch() {
		// The chain was reset: the anchor does not belong to it any more.
		p.discardAnchor()
	}
	if p.baseline == nil {
		meta, path, err := p.produce(ctx)
		if err != nil {
			return protocol.SnapshotMeta{}, nil, err
		}
		p.baseline = &slot{epoch: p.sp.Epoch(), path: path, meta: meta, release: p.releaseAnchor}
	}

	b := p.baseline
	file, err := os.Open(b.path)
	if err != nil {
		p.discardAnchor()
		return protocol.SnapshotMeta{}, nil, fmt.Errorf("snapshot: open %s: %w", b.path, err)
	}
	b.readers++
	return b.meta, &snapshotFile{slot: b, file: file}, nil
}

// Copy writes a copy of the primary database.
//
// The copy is the database as it is now: it does not suspend the capture, it
// does not move the capture cursor of the driver and it does not drain the
// chain of the spool. The copy is not the anchor of the chain.
//
// The peers of the full mode that ask for a copy at the same time share the
// file of it. The file is removed when the producer is released or when the
// last reader of it is closed.
func (p *Producer) Copy(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	p.copyMu.Lock()
	defer p.copyMu.Unlock()

	if p.copy != nil && p.copy.epoch != p.sp.Epoch() {
		// The chain was reset: the copy does not belong to it any more.
		p.discardCopy()
	}
	if p.copy == nil {
		meta, path, err := p.produceCopy(ctx)
		if err != nil {
			if path != "" {
				_ = os.Remove(path)
			}
			return protocol.SnapshotMeta{}, nil, err
		}
		p.copy = &slot{epoch: p.sp.Epoch(), path: path, meta: meta, release: p.releaseCopy}
	}

	c := p.copy
	file, err := os.Open(c.path)
	if err != nil {
		p.discardCopy()
		return protocol.SnapshotMeta{}, nil, fmt.Errorf("snapshot: open %s: %w", c.path, err)
	}
	c.readers++
	return c.meta, &snapshotFile{slot: c, file: file}, nil
}

// Release removes the files of the producer.
//
// The readers that hold a file of the producer open keep reading it: the file
// is removed from the disk, the open file stays valid.
func (p *Producer) Release() {
	p.mu.Lock()
	p.discardAnchor()
	p.mu.Unlock()
	p.copyMu.Lock()
	p.discardCopy()
	p.copyMu.Unlock()
}

// discardAnchor removes the file of the anchor of the chain.
//
// The caller holds the lock of the anchor lane.
func (p *Producer) discardAnchor() {
	if p.baseline == nil {
		return
	}
	_ = os.Remove(p.baseline.path)
	p.baseline = nil
}

// discardCopy removes the file of the copy of the primary database.
//
// The caller holds the lock of the copy lane.
func (p *Producer) discardCopy() {
	if p.copy == nil {
		return
	}
	_ = os.Remove(p.copy.path)
	p.copy = nil
}

// releaseAnchor gives the file of the anchor back.
//
// The file is removed when the last reader of it is closed. The anchor of the
// reader is the one it opened: the chain may have moved on and the producer
// may hold another anchor now.
func (p *Producer) releaseAnchor(s *slot) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s.readers--
	if s.readers > 0 {
		return
	}
	_ = os.Remove(s.path)
	if p.baseline == s {
		p.baseline = nil
	}
}

// releaseCopy gives the file of the copy back.
//
// The file is removed when the last reader of it is closed.
func (p *Producer) releaseCopy(s *slot) {
	p.copyMu.Lock()
	defer p.copyMu.Unlock()
	s.readers--
	if s.readers > 0 {
		return
	}
	_ = os.Remove(s.path)
	if p.copy == s {
		p.copy = nil
	}
}

// produce takes an anchor of the chain and drains the chain to its boundary.
//
// The file of the anchor is left on the disk: the producer keeps it as the
// anchor of the chain.
func (p *Producer) produce(ctx context.Context) (protocol.SnapshotMeta, string, error) {
	var err error
	for attempt := 0; attempt < snapshotAttempts; attempt++ {
		var path string
		var meta protocol.SnapshotMeta
		meta, path, err = p.snapshotOnce(ctx)
		if err == nil {
			return meta, path, nil
		}
		if path != "" {
			_ = os.Remove(path)
		}
		if !errors.Is(err, errRetry) {
			return protocol.SnapshotMeta{}, "", err
		}
	}
	return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: the snapshot failed after %d attempts: %w", snapshotAttempts, err)
}

// snapshotOnce takes an anchor of the chain and drains the chain to its
// boundary.
//
// The path of the file of the anchor is returned when the file was written:
// the caller removes it when the anchor did not succeed.
func (p *Producer) snapshotOnce(ctx context.Context) (meta protocol.SnapshotMeta, path string, err error) {
	// The anchor belongs to the chain of this epoch. The chain may not be
	// reset while the anchor is taken: the anchor would be the state of a
	// database that the chain does not cover any more.
	epoch := p.sp.Epoch()

	// The capture was closed before the anchor: the anchor opens it again.
	// A failure closes it again.
	capturing := p.drv.Capturing()

	resume, err := p.cap.Suspend(ctx)
	if err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: suspend the capture: %w", err)
	}
	resumed := false
	defer func() {
		if err != nil && !capturing {
			// The anchor opened the capture and the anchor did not come
			// out: the capture is closed again. It is closed before it
			// continues: a capture round that runs in between would append
			// the increments of a boundary the chain never drained.
			p.drv.StopCapture()
		}
		if !resumed {
			resume()
		}
	}()

	ack, path, err := p.anchor(ctx, epoch)
	if err != nil {
		return protocol.SnapshotMeta{}, path, err
	}
	// The capture continues: the checksum of the manifest reads the file of
	// the anchor only and it does not have to stand still.
	resume()
	resumed = true
	meta, err = p.meta(ctx, path, ack, epoch)
	if err != nil {
		return meta, path, err
	}
	return meta, path, nil
}

// anchor takes the anchor of the chain and drains the chain to its boundary.
//
// The anchor opens the capture of the driver: the frames that were committed
// after the boundary stay in the log until the capture took them.
//
// The path of the file of the anchor is returned when the file was written:
// the caller removes it when the anchor did not succeed.
func (p *Producer) anchor(ctx context.Context, epoch uint64) (spool.Ack, string, error) {
	// The stream holds every transaction that was captured.
	if err := p.sp.Flush(ctx); err != nil {
		return spool.Ack{}, "", fmt.Errorf("snapshot: flush the spool: %w", err)
	}
	if err := p.sp.Sync(ctx); err != nil {
		return spool.Ack{}, "", fmt.Errorf("snapshot: sync the spool: %w", err)
	}
	ack, err := p.sp.Durable()
	if err != nil {
		return spool.Ack{}, "", fmt.Errorf("snapshot: the durable acknowledgement of the spool: %w", err)
	}

	// The anchor is the state of the database at its boundary.
	path, err := p.snapshotPath()
	if err != nil {
		return spool.Ack{}, "", err
	}
	snap, err := p.drv.Anchor(ctx, path)
	if err != nil {
		return ack, path, fmt.Errorf("snapshot: take the anchor: %w", err)
	}
	boundary := snap.Pos

	// The stream was reset while the anchor was taken: the anchor does not
	// belong to the stream of this epoch and the drain would write the
	// increments of the old stream into the new one.
	if p.sp.Epoch() != epoch {
		return ack, path, errStreamReset
	}

	// The transactions that were committed while the anchor was taken are
	// not in the stream yet. They are drained into the spool, so that the
	// stream ends at the boundary of the anchor.
	if ack.Seq > 0 {
		if err := p.drain(ctx, ack, boundary); err != nil {
			return ack, path, err
		}
		ack, err = p.sp.Durable()
		if err != nil {
			return ack, path, fmt.Errorf("snapshot: the durable acknowledgement of the spool: %w", err)
		}
		// The stream was reset while it was drained.
		if p.sp.Epoch() != epoch {
			return ack, path, errStreamReset
		}
	}
	return ack, path, nil
}

// produceCopy takes a copy of the primary database.
//
// The file of the copy is left on the disk: the producer keeps it for the
// peers that read it.
func (p *Producer) produceCopy(ctx context.Context) (protocol.SnapshotMeta, string, error) {
	epoch := p.sp.Epoch()
	// The baseline of the copy is the sequence number the chain had before
	// the copy was taken: the copy holds every transaction that was
	// committed before it. A sequence number that is read afterwards names
	// transactions the copy does not hold.
	ack, err := p.sp.Durable()
	if err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: the durable acknowledgement of the spool: %w", err)
	}
	path, err := p.snapshotPath()
	if err != nil {
		return protocol.SnapshotMeta{}, "", err
	}
	if _, err := p.drv.Copy(ctx, path); err != nil {
		return protocol.SnapshotMeta{}, path, fmt.Errorf("snapshot: take the copy: %w", err)
	}
	if p.sp.Epoch() != epoch {
		// The chain was reset while the copy was taken: the copy does not
		// belong to the chain of this epoch.
		return protocol.SnapshotMeta{}, path, errStreamReset
	}
	meta, err := p.meta(ctx, path, ack, epoch)
	if err != nil {
		return protocol.SnapshotMeta{}, path, err
	}
	return meta, path, nil
}

// snapshotPath returns the path of the file of a snapshot.
//
// The name is unique, two snapshots of two databases may live in the same
// directory.
func (p *Producer) snapshotPath() (string, error) {
	f, err := os.CreateTemp(p.cfg.Dir, "snapshot-*.db")
	if err != nil {
		return "", fmt.Errorf("snapshot: create a temporary file: %w", err)
	}
	path := f.Name()
	_ = f.Close()
	return path, nil
}

// drain appends the transactions between the stream and the boundary of the
// anchor to the spool.
//
// The log was reset before the anchor was taken: the frames of the old
// generation are gone and the stream ends in a generation that is not the one
// of the log. The transactions of the new generation are read from its first
// frame: the stream covers the database again and the baseline of the anchor
// is the end of the stream.
//
// The log was reset while the anchor was taken: the transactions between the
// stream and the boundary are gone. The anchor is taken again.
func (p *Producer) drain(ctx context.Context, ack spool.Ack, boundary driver.Position) error {
	if ack.Seq == 0 {
		// The stream is empty, the anchor is the baseline of the stream
		// that follows it.
		return nil
	}
	if boundary.Salt1 == 0 && boundary.Salt2 == 0 {
		// The anchor is not bound to a generation of the write-ahead log:
		// the file of the database holds every change that was committed
		// and the stream ends at the baseline of the anchor.
		return nil
	}
	from := driver.Position{
		Salt1:     ack.Pos.Salt1,
		Salt2:     ack.Pos.Salt2,
		Frame:     ack.Pos.Frame,
		WALOffset: ack.Pos.WALOffset,
	}
	if ack.Pos.Salt1 != boundary.Salt1 || ack.Pos.Salt2 != boundary.Salt2 {
		// The log was reset after the stream ended: the frames of the old
		// generation are gone. The transactions of the new generation are
		// read from its first frame.
		from = driver.Position{Salt1: boundary.Salt1, Salt2: boundary.Salt2}
	}
	if boundary.Frame <= from.Frame {
		// The stream already ends at the boundary of the anchor.
		return nil
	}
	batch, err := p.drv.ReadChanges(ctx, from)
	if err != nil {
		return fmt.Errorf("%w: read the changes: %w", errRetry, err)
	}
	for _, change := range batch.Changes {
		if change.Pos.Frame > boundary.Frame {
			// The transaction was committed after the boundary of the
			// anchor, it belongs to the stream that follows it.
			break
		}
		tx := spool.Tx{
			Pos: spool.Pos{
				Salt1:     change.Pos.Salt1,
				Salt2:     change.Pos.Salt2,
				Frame:     change.Pos.Frame,
				WALOffset: change.Pos.WALOffset,
			},
			CommitPages: change.CommitPages,
		}
		for _, page := range change.Pages {
			tx.Pages = append(tx.Pages, spool.Page{Pgno: page.Pgno, Data: page.Data})
		}
		if err := p.sp.Append(ctx, tx); err != nil {
			return fmt.Errorf("snapshot: append a transaction to the spool: %w", err)
		}
	}
	if err := p.sp.Flush(ctx); err != nil {
		return fmt.Errorf("snapshot: flush the spool: %w", err)
	}
	if err := p.sp.Sync(ctx); err != nil {
		return fmt.Errorf("snapshot: sync the spool: %w", err)
	}
	return nil
}

// meta returns the manifest of the snapshot at path.
//
// The baseline of the snapshot is the sequence number of the last
// transaction the stream holds. The epoch is the one the snapshot was taken
// in: the stream may have been reset since, the snapshot does not belong to
// the new stream.
func (p *Producer) meta(ctx context.Context, path string, ack spool.Ack, epoch uint64) (protocol.SnapshotMeta, error) {
	info, err := os.Stat(path)
	if err != nil {
		return protocol.SnapshotMeta{}, fmt.Errorf("snapshot: stat %s: %w", path, err)
	}
	f, err := os.Open(path)
	if err != nil {
		return protocol.SnapshotMeta{}, fmt.Errorf("snapshot: open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	var head [headerSize]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return protocol.SnapshotMeta{}, fmt.Errorf("snapshot: read the header of %s: %w", path, err)
	}
	pageSize := uint32(binary.BigEndian.Uint16(head[headerPageSize : headerPageSize+2]))
	if pageSize == 1 {
		// The header names the page size 65536 as the value one.
		pageSize = 65536
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return protocol.SnapshotMeta{}, fmt.Errorf("snapshot: read %s: %w", path, err)
	}
	var checksum [32]byte
	copy(checksum[:], h.Sum(nil))
	return protocol.SnapshotMeta{
		FormatVersion: 1,
		DatabaseID:    segment.DatabaseID(p.cfg.DatabaseID),
		StreamID:      p.cfg.StreamID,
		Epoch:         epoch,
		BaselineSeq:   ack.Seq,
		PageSize:      pageSize,
		Bytes:         uint64(info.Size()),
		Checksum:      checksum,
	}, nil
}

// snapshotFile is the reader of the file of a snapshot.
//
// The file is removed when the last reader of it is closed.
type snapshotFile struct {
	slot *slot
	file *os.File
	once sync.Once
}

// Read reads a part of the file of the snapshot.
func (s *snapshotFile) Read(p []byte) (int, error) {
	return s.file.Read(p)
}

// ReadAt reads a part of the file of the snapshot at an offset.
func (s *snapshotFile) ReadAt(p []byte, off int64) (int, error) {
	return s.file.ReadAt(p, off)
}

// Close closes the file of the snapshot and gives it back.
func (s *snapshotFile) Close() error {
	var err error
	s.once.Do(func() {
		err = s.file.Close()
		s.slot.release(s.slot)
	})
	return err
}
