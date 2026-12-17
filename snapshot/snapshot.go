// Package snapshot produces the snapshots of a primary database.
//
// The source of a relay sends a snapshot to a backup that has no baseline.
// The snapshot is a consistent copy of the primary database and it is bound
// to the sequence number of the last transaction of the stream it holds.
//
// The bootstrap of a snapshot suspends the capture of the primary database:
// the snapshot and the drain that follows it have to see the same
// transactions. The business keeps writing while the snapshot is taken.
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
// The producer keeps one baseline of the stream of the spool: the peers that
// ask for a baseline share the file of it. The file is removed when the stream
// moves on or when the producer is released; the readers that hold it open
// keep reading it.
type Producer struct {
	cfg Config
	drv *driver.Driver
	sp  *spool.Spool
	cap Capture

	// mu serializes the snapshots: the capture is suspended while a
	// snapshot is taken.
	mu sync.Mutex
	// baseline is the baseline of the stream of the spool.
	baseline *baseline
}

// baseline is the file of a baseline of the stream of the spool.
//
// The baseline belongs to the stream it was produced in: it is of no use any
// more when the stream is reset.
type baseline struct {
	// epoch is the generation of the stream the baseline belongs to.
	epoch uint64
	// path is the file of the baseline.
	path string
	// meta is the manifest of the baseline.
	meta protocol.SnapshotMeta
	// readers is the number of the readers that hold the file open.
	readers int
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

// Snapshot writes a consistent snapshot of the primary database.
//
// The snapshot is the state of the database at the boundary it is bound to.
// The stream of the spool is drained to that boundary, so that the increments
// that follow the baseline of the snapshot bring the database up to date
// without a gap and without a repeat.
//
// The stream of the spool holds one baseline: the peers that ask for one
// share the file of it. The file is removed when the stream moves on, when the
// producer is released or when the last reader of it is closed.
func (p *Producer) Snapshot(ctx context.Context) (protocol.SnapshotMeta, io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.baseline != nil && p.baseline.epoch != p.sp.Epoch() {
		// The stream was reset: the baseline does not belong to it any more.
		p.discardBaseline()
	}
	if p.baseline == nil {
		meta, path, err := p.produce(ctx)
		if err != nil {
			return protocol.SnapshotMeta{}, nil, err
		}
		p.baseline = &baseline{epoch: p.sp.Epoch(), path: path, meta: meta}
	}

	b := p.baseline
	file, err := os.Open(b.path)
	if err != nil {
		p.discardBaseline()
		return protocol.SnapshotMeta{}, nil, fmt.Errorf("snapshot: open %s: %w", b.path, err)
	}
	b.readers++
	return b.meta, &snapshotFile{producer: p, baseline: b, file: file}, nil
}

// Release removes the baseline of the stream of the spool.
//
// The readers that hold the file of the baseline open keep reading it: the
// file is removed from the disk, the open file stays valid.
func (p *Producer) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.discardBaseline()
}

// discardBaseline removes the file of the baseline of the stream.
//
// The caller holds the lock of the producer.
func (p *Producer) discardBaseline() {
	if p.baseline == nil {
		return
	}
	_ = os.Remove(p.baseline.path)
	p.baseline = nil
}

// releaseBaseline gives the file of the baseline back.
//
// The file is removed when the last reader of it is closed. The baseline of
// the reader is the one it opened: the stream may have moved on and the
// producer may hold another baseline now.
func (p *Producer) releaseBaseline(b *baseline) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b.readers--
	if b.readers > 0 {
		return
	}
	_ = os.Remove(b.path)
	if p.baseline == b {
		p.baseline = nil
	}
}

// produce takes a snapshot of the primary database and drains the stream of
// the spool to its boundary.
//
// The file of the snapshot is left on the disk: the producer keeps it as the
// baseline of the stream.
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

// snapshotOnce takes a snapshot and drains the stream to its boundary.
//
// The path of the file of the snapshot is returned when the file was written:
// the caller removes it when the snapshot did not succeed.
func (p *Producer) snapshotOnce(ctx context.Context) (protocol.SnapshotMeta, string, error) {
	// The snapshot belongs to the stream of this epoch. The stream may not be
	// reset while the snapshot is taken: the snapshot would be the state of
	// a database that the stream does not cover any more.
	epoch := p.sp.Epoch()

	resume, err := p.cap.Suspend(ctx)
	if err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: suspend the capture: %w", err)
	}
	defer resume()

	// The stream holds every transaction that was captured.
	if err := p.sp.Flush(ctx); err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: flush the spool: %w", err)
	}
	if err := p.sp.Sync(ctx); err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: sync the spool: %w", err)
	}
	ack, err := p.sp.Durable()
	if err != nil {
		return protocol.SnapshotMeta{}, "", fmt.Errorf("snapshot: the durable acknowledgement of the spool: %w", err)
	}

	// The snapshot is the state of the database at its boundary.
	path, err := p.snapshotPath()
	if err != nil {
		return protocol.SnapshotMeta{}, "", err
	}
	snap, err := p.drv.Snapshot(ctx, path)
	if err != nil {
		return protocol.SnapshotMeta{}, path, fmt.Errorf("snapshot: take the snapshot: %w", err)
	}
	boundary := snap.Pos

	// The stream was reset while the snapshot was taken: the snapshot does
	// not belong to the stream of this epoch and the drain would write the
	// increments of the old stream into the new one.
	if p.sp.Epoch() != epoch {
		return protocol.SnapshotMeta{}, path, errStreamReset
	}

	// The transactions that were committed while the snapshot was taken
	// are not in the stream yet. They are drained into the spool, so that
	// the stream ends at the boundary of the snapshot.
	if ack.Seq > 0 {
		if err := p.drain(ctx, ack, boundary); err != nil {
			return protocol.SnapshotMeta{}, path, err
		}
		ack, err = p.sp.Durable()
		if err != nil {
			return protocol.SnapshotMeta{}, path, fmt.Errorf("snapshot: the durable acknowledgement of the spool: %w", err)
		}
		// The stream was reset while it was drained.
		if p.sp.Epoch() != epoch {
			return protocol.SnapshotMeta{}, path, errStreamReset
		}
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
// snapshot to the spool.
//
// The log was reset before the snapshot was taken: the frames of the old
// generation are gone and the stream ends in a generation that is not the one
// of the log. The transactions of the new generation are read from its first
// frame: the stream covers the database again and the baseline of the snapshot
// is the end of the stream.
//
// The log was reset while the snapshot was taken: the transactions between
// the stream and the boundary are gone. The snapshot is taken again.
func (p *Producer) drain(ctx context.Context, ack spool.Ack, boundary driver.Position) error {
	if ack.Seq == 0 {
		// The stream is empty, the snapshot is the baseline of the stream
		// that follows it.
		return nil
	}
	if boundary.Salt1 == 0 && boundary.Salt2 == 0 {
		// The snapshot is not bound to a generation of the write-ahead log:
		// the file of the database holds every change that was committed
		// and the stream ends at the baseline of the snapshot.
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
		// The stream already ends at the boundary of the snapshot.
		return nil
	}
	batch, err := p.drv.ReadChanges(ctx, from)
	if err != nil {
		return fmt.Errorf("%w: read the changes: %w", errRetry, err)
	}
	for _, change := range batch.Changes {
		if change.Pos.Frame > boundary.Frame {
			// The transaction was committed after the boundary of the
			// snapshot, it belongs to the stream that follows it.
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

// snapshotFile is the reader of the file of a baseline.
//
// The file is removed when the last reader of it is closed.
type snapshotFile struct {
	producer *Producer
	baseline *baseline
	file     *os.File
	once     sync.Once
}

// Read reads a part of the file of the snapshot.
func (s *snapshotFile) Read(p []byte) (int, error) {
	return s.file.Read(p)
}

// Close closes the file of the snapshot and gives it back.
func (s *snapshotFile) Close() error {
	var err error
	s.once.Do(func() {
		err = s.file.Close()
		s.producer.releaseBaseline(s.baseline)
	})
	return err
}
