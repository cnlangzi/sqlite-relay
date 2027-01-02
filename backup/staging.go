package backup

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/cnlangzi/sqlite-relay/internal/diskfree"
	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// The bounds of the staging log. The log lives next to the backup database:
// it holds the increments that arrive while the baseline is verified. A log
// that reaches the bound stops advancing the staged sequence number and the
// acknowledgement; the source keeps the segments above the durable frontier.
var (
	// stagingMaxBytes bounds the size of the staging log.
	stagingMaxBytes int64 = 16 << 30
	// stagingMinFreeBytes is the free space kept on the volume of the
	// staging log.
	stagingMinFreeBytes uint64 = 64 << 20
)

// Errors of the staging log.
var (
	// errStagingFull reports that the staging log reached its bound.
	errStagingFull = errors.New("backup: the staging log is full")
	// errStagingInvalid reports that the staging log does not belong to
	// the pending baseline.
	errStagingInvalid = errors.New("backup: the staging log does not match the pending baseline")
)

// stagingIdentity binds a staging log to a baseline.
type stagingIdentity struct {
	databaseID  [16]byte
	epoch       uint64
	baselineSeq uint64
	pageSize    uint32
}

// stagingMaxRecordBytes is the largest record segment.Read accepts: the
// header and a payload of MaxBytes with its trailer.
const stagingMaxRecordBytes = segment.HeaderSize + segment.MaxBytes

// stagingLog is the append-only log of the increments that are staged while
// the baseline is verified. Every record is a four byte big endian length
// followed by one segment; a record is written at a flush barrier.
//
// The log is not safe for concurrent use: the caller serializes its writes
// with the applier.
type stagingLog struct {
	path string
	id   stagingIdentity

	// file receives the records and patches their lengths.
	file *os.File
	// committed is the number of bytes of the complete records.
	committed int64
	// stagedSeq is the sequence number of the last complete record.
	stagedSeq uint64

	// recOpen reports that a record is being written.
	recOpen bool
	// recStart is the offset of the length prefix of the open record.
	recStart int64
	// recWriter encodes the transactions of the open record.
	recWriter *segment.Writer
	// recCount counts the bytes of the open record after its length prefix.
	recCount *countWriter
	// lastBufSeq is the sequence number of the last transaction of the
	// open record.
	lastBufSeq uint64
}

// countWriter counts the bytes it writes.
type countWriter struct {
	w io.Writer
	n int64
}

// Write writes p and counts its bytes.
func (w *countWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

// createStaging creates an empty staging log for a baseline.
func createStaging(path string, id stagingIdentity) (*stagingLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("backup: create the staging log: %w", err)
	}
	if err := relay.SyncDir(filepath.Dir(path)); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &stagingLog{path: path, id: id, file: f, stagedSeq: id.baselineSeq, lastBufSeq: id.baselineSeq}, nil
}

// recoverStaging opens the staging log of a baseline and recovers its
// complete prefix.
//
// A trailing record that is incomplete or does not pass its checksum is
// truncated. A record that belongs to another baseline or a sequence number
// that does not follow the baseline makes the log invalid.
func recoverStaging(path string, id stagingIdentity) (*stagingLog, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		if os.IsNotExist(err) {
			return createStaging(path, id)
		}
		return nil, fmt.Errorf("backup: open the staging log: %w", err)
	}
	s := &stagingLog{path: path, id: id, file: f, stagedSeq: id.baselineSeq, lastBufSeq: id.baselineSeq}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("backup: stat the staging log: %w", err)
	}
	size := info.Size()
	pos := int64(0)
	expected := id.baselineSeq + 1
	truncated := false
	for pos < size {
		seg, next, err := readStagingRecord(f, pos, size)
		if err != nil {
			truncated = true
			break
		}
		if err := id.validateSegment(seg); err != nil {
			_ = f.Close()
			return nil, err
		}
		for _, tx := range seg.Txs {
			if tx.Seq != expected {
				_ = f.Close()
				return nil, fmt.Errorf("%w: the transaction %d does not follow %d", errStagingInvalid, tx.Seq, expected-1)
			}
			expected++
			s.stagedSeq = tx.Seq
		}
		pos = next
	}
	if truncated || pos != size {
		if err := f.Truncate(pos); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("backup: truncate the staging log: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("backup: sync the staging log: %w", err)
		}
	}
	s.committed = pos
	s.lastBufSeq = s.stagedSeq
	return s, nil
}

// validateSegment checks that a segment belongs to the identity of the log.
func (id stagingIdentity) validateSegment(seg *segment.Segment) error {
	if seg.Header.DatabaseID != id.databaseID {
		return fmt.Errorf("%w: the segment belongs to another database", errStagingInvalid)
	}
	if seg.Header.Epoch != id.epoch {
		return fmt.Errorf("%w: the epoch of the segment is %d, the staging log is %d", errStagingInvalid, seg.Header.Epoch, id.epoch)
	}
	if seg.Header.PageSize != id.pageSize {
		return fmt.Errorf("%w: the page size of the segment is %d, the staging log is %d", errStagingInvalid, seg.Header.PageSize, id.pageSize)
	}
	return nil
}

// readStagingRecord reads one record at its offset. It does not read past
// committed.
func readStagingRecord(f *os.File, off, committed int64) (*segment.Segment, int64, error) {
	if off < 0 || off+4 > committed {
		return nil, off, io.ErrUnexpectedEOF
	}
	var lb [4]byte
	if _, err := f.ReadAt(lb[:], off); err != nil {
		return nil, off, err
	}
	length := int64(binary.BigEndian.Uint32(lb[:]))
	if length <= 0 || length > stagingMaxRecordBytes || off+4+length > committed {
		return nil, off, fmt.Errorf("%w: the record at %d holds %d bytes", errStagingInvalid, off, length)
	}
	buf := make([]byte, length)
	if _, err := f.ReadAt(buf, off+4); err != nil {
		return nil, off, err
	}
	seg, err := segment.Read(bytes.NewReader(buf))
	if err != nil {
		return nil, off, err
	}
	return seg, off + 4 + length, nil
}

// apply appends a transaction to the open record.
//
// A transaction that is already durable in the log is ignored. A transaction
// that does not follow the durable frontier is refused: the caller has to
// discard the unflushed record and resend from the frontier.
func (s *stagingLog) apply(tx segment.Tx) error {
	if tx.Seq <= s.stagedSeq {
		return nil
	}
	if s.recOpen {
		if tx.Seq <= s.lastBufSeq {
			return nil
		}
		if tx.Seq != s.lastBufSeq+1 {
			if err := s.resetRecord(); err != nil {
				return err
			}
		}
	}
	if !s.recOpen {
		if tx.Seq != s.stagedSeq+1 {
			return fmt.Errorf("backup: the staged transaction %d does not follow %d", tx.Seq, s.stagedSeq)
		}
		if err := s.checkSpace(tx); err != nil {
			return err
		}
		if err := s.startRecord(tx.Seq); err != nil {
			return err
		}
	} else if err := s.checkSpace(tx); err != nil {
		return err
	}
	if err := s.recWriter.WriteTx(tx); err != nil {
		_ = s.resetRecord()
		return fmt.Errorf("backup: stage the transaction %d: %w", tx.Seq, err)
	}
	s.lastBufSeq = tx.Seq
	return nil
}

// checkSpace checks the bound and the free space of the volume before a
// transaction is written.
func (s *stagingLog) checkSpace(tx segment.Tx) error {
	size := int64(segment.HeaderSize + 4 + segment.TrailerSize + 16)
	for _, p := range tx.Pages {
		size += int64(4 + len(p.Data))
	}
	prospective := s.committed + size
	if s.recOpen {
		prospective += s.recCount.n
	}
	if stagingMaxBytes > 0 && prospective > stagingMaxBytes {
		return fmt.Errorf("%w: the staging log would hold %d bytes, the limit is %d", errStagingFull, prospective, stagingMaxBytes)
	}
	free, _, err := diskfree.Space(s.path)
	if err != nil {
		return fmt.Errorf("backup: read the free space of the staging log: %w", err)
	}
	if free < stagingMinFreeBytes+uint64(size) {
		return fmt.Errorf("%w: the volume holds %d bytes, the margin is %d", errStagingFull, free, stagingMinFreeBytes)
	}
	return nil
}

// startRecord starts a record that begins with seq.
func (s *stagingLog) startRecord(seq uint64) error {
	var zero [4]byte
	if _, err := s.file.WriteAt(zero[:], s.committed); err != nil {
		return fmt.Errorf("backup: write the staging record: %w", err)
	}
	s.recStart = s.committed
	ow := io.NewOffsetWriter(s.file, s.committed+4)
	s.recCount = &countWriter{w: ow}
	w, err := segment.NewWriter(s.recCount, segment.Header{
		Version:    segment.Version,
		DatabaseID: s.id.databaseID,
		Epoch:      s.id.epoch,
		SeqStart:   seq,
		PageSize:   s.id.pageSize,
	})
	if err != nil {
		s.recCount = nil
		return err
	}
	s.recWriter = w
	s.recOpen = true
	s.lastBufSeq = seq - 1
	return nil
}

// resetRecord discards the unflushed record. The open record is forgotten
// even when the file cannot be truncated: the durable prefix ends at
// committed, so the stale bytes are ignored or overwritten by the next record.
func (s *stagingLog) resetRecord() error {
	var err error
	if s.file != nil {
		if terr := s.file.Truncate(s.committed); terr != nil {
			err = fmt.Errorf("backup: truncate the staging log: %w", terr)
		}
	}
	s.recOpen = false
	s.recWriter = nil
	s.recCount = nil
	s.lastBufSeq = s.stagedSeq
	return err
}

// flush closes the open record, syncs the staging log and advances the
// staged sequence number.
func (s *stagingLog) flush() error {
	if !s.recOpen {
		return nil
	}
	if _, err := s.recWriter.Close(segment.Pos{}); err != nil {
		_ = s.resetRecord()
		return fmt.Errorf("backup: close the staging record: %w", err)
	}
	length := s.recCount.n
	if length <= 0 || length > stagingMaxRecordBytes {
		_ = s.resetRecord()
		return fmt.Errorf("backup: the staging record is %d bytes long", length)
	}
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(length))
	if _, err := s.file.WriteAt(lb[:], s.recStart); err != nil {
		_ = s.resetRecord()
		return fmt.Errorf("backup: write the length of the staging record: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		_ = s.resetRecord()
		return fmt.Errorf("backup: sync the staging log: %w", err)
	}
	s.committed = s.recStart + 4 + length
	s.stagedSeq = s.lastBufSeq
	s.recOpen = false
	s.recWriter = nil
	s.recCount = nil
	return nil
}

// close closes the file of the staging log.
func (s *stagingLog) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
}

// remove closes and removes the staging log.
func (s *stagingLog) remove() error {
	s.close()
	if err := os.Remove(s.path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("backup: remove the staging log: %w", err)
	}
	if err := relay.SyncDir(filepath.Dir(s.path)); err != nil {
		return err
	}
	return nil
}
