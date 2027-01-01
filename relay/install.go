package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"

	_ "github.com/mattn/go-sqlite3"
)

// ErrSnapshotRequired reports that the relay has no baseline and that it
// needs a snapshot of the primary database.
var ErrSnapshotRequired = errors.New("relay: a snapshot is required")

// The rhythm of the resume record of a snapshot.
//
// The record is written after the data of the snapshot was synced: a resume
// trusts the prefixes the record names and ignores the bytes outside of them.
const (
	// snapshotFlushBytes is the number of bytes a snapshot may advance
	// before the resume record is written.
	snapshotFlushBytes = 8 << 20
	// snapshotFlushInterval is the time between two writes of the resume
	// record while the snapshot downloads.
	snapshotFlushInterval = 2 * time.Second
)

// Options configures the installer of a baseline.
type Options struct {
	// Prepare is called with the file of the snapshot before it replaces the
	// database. The role of the relay uses it to bring the file into the
	// shape its database needs.
	Prepare func(f *os.File, meta protocol.SnapshotMeta) error
	// Cleanup removes the files that belong to the database next to it. It
	// is called before the file of the snapshot replaces the database.
	Cleanup func() error
	// Verify checks the integrity of the snapshot before it is installed.
	// It is off by default.
	Verify bool
}

// Installer installs the baseline of a database.
//
// The bytes of the snapshot are written into a temporary file next to the
// database. The file replaces the database when the snapshot is committed.
//
// The installer writes the state of the relay: the phase of the relay, the
// generation of the stream it is part of and the sequence number of the
// baseline. The role of the relay adds the fields it needs to the state.
//
// The writes of the lanes of a snapshot are safe for concurrent use.
type Installer struct {
	dir       string
	dbPath    string
	statePath string

	// state is the state of the relay.
	state State
	// opts are the settings of the installation.
	opts Options

	// mu serializes the writes of the lanes and the lifecycle of the
	// snapshot.
	mu sync.Mutex
	// snap is the snapshot that is on its way to the relay.
	snap *snapshotInstall
}

// NewInstaller returns the installer of the baseline of a database.
//
// The state of the relay is the state the installer writes.
func NewInstaller(dir, dbPath, statePath string, st State, opts Options) *Installer {
	return &Installer{
		dir:       dir,
		dbPath:    dbPath,
		statePath: statePath,
		state:     st,
		opts:      opts,
	}
}

// snapshotRange is the range of a lane of the transfer.
type snapshotRange struct {
	start uint64
	end   uint64
}

// snapshotInstall is a snapshot that is on its way to the relay.
type snapshotInstall struct {
	// file is the file that receives the bytes of the snapshot.
	file *os.File
	// path is the path of the file.
	path string
	// resumePath is the path of the resume record.
	resumePath string
	// meta is the manifest of the snapshot.
	meta protocol.SnapshotMeta
	// lanes is the number of the lanes of the transfer.
	lanes int
	// ranges is the range of every lane.
	ranges []snapshotRange
	// received is the number of bytes every lane holds.
	received []uint64
	// written is the number of bytes of every lane that were written.
	written uint64
	// flushed is the number of bytes the resume record covers.
	flushed uint64
	// lastFlush is the time the resume record was written last.
	lastFlush time.Time
}

// ResumeSnapshot returns the snapshot that is partly on the disk.
//
// The record on the disk names the manifest of the partial snapshot, the
// number of its lanes and the bytes every lane holds. A record that does not
// match the file next to it is not a partial snapshot.
func (i *Installer) ResumeSnapshot() (protocol.SnapshotResume, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.snap != nil {
		return protocol.SnapshotResume{
			Meta:     i.snap.meta,
			Lanes:    i.snap.lanes,
			Received: append([]uint64(nil), i.snap.received...),
		}, true
	}
	resume, _, ok := i.diskResumeLocked()
	return resume, ok
}

// BeginSnapshot starts or continues the installation of a snapshot.
//
// The bytes of the snapshot are written into a temporary file next to the
// database. The file replaces the database when the snapshot is committed.
// The returned writer receives the ranges of the lanes at their offsets and
// it is safe for concurrent use.
func (i *Installer) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta, lanes int) (protocol.SnapshotWriter, error) {
	if lanes < 1 || lanes > protocol.MaxSnapshotLanes {
		return nil, fmt.Errorf("relay: the number of the snapshot lanes is %d", lanes)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.snap != nil {
		return nil, errors.New("relay: a snapshot is already on its way")
	}
	path := i.dbPath + ".new"
	resumePath := path + ".resume"
	ranges := make([]snapshotRange, lanes)
	for k := range lanes {
		start, end := protocol.LaneRange(meta.Bytes, uint8(k), uint8(lanes))
		ranges[k] = snapshotRange{start: start, end: end}
	}
	received := make([]uint64, lanes)
	var f *os.File
	var err error
	resumed := false
	if resume, rec, ok := i.diskResumeLocked(); ok && rec.Lanes == lanes && resume.Meta == meta {
		f, err = os.OpenFile(path, os.O_RDWR, 0o644)
		if err == nil {
			received = append([]uint64(nil), resume.Received...)
			resumed = true
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("relay: open %s: %w", path, err)
		}
	}
	if !resumed {
		_ = os.Remove(resumePath)
		f, err = os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
		if err != nil {
			return nil, fmt.Errorf("relay: create %s: %w", path, err)
		}
	}
	var written uint64
	for _, got := range received {
		written += got
	}
	s := &snapshotInstall{
		file:       f,
		path:       path,
		resumePath: resumePath,
		meta:       meta,
		lanes:      lanes,
		ranges:     ranges,
		received:   received,
		written:    written,
		flushed:    written,
		lastFlush:  time.Now(),
	}
	if !resumed {
		// The record of the fresh file starts with no bytes: a crash
		// before the first flush finds the file and its identity.
		if err := s.flushResumeLocked(); err != nil {
			_ = f.Close()
			_ = os.Remove(path)
			_ = os.Remove(resumePath)
			return nil, err
		}
	}
	i.snap = s
	return &snapshotWriter{inst: i, snap: s}, nil
}

// snapshotResumeRecord is the record of a partial snapshot on the disk.
type snapshotResumeRecord struct {
	FormatVersion uint32   `json:"formatVersion"`
	DatabaseID    string   `json:"databaseID"`
	StreamID      uint64   `json:"streamID"`
	Epoch         uint64   `json:"epoch"`
	BaselineSeq   uint64   `json:"baselineSeq"`
	PageSize      uint32   `json:"pageSize"`
	Bytes         uint64   `json:"bytes"`
	Checksum      string   `json:"checksum"`
	Lanes         int      `json:"lanes"`
	Received      []uint64 `json:"received"`
}

// record returns the record of the partial snapshot.
func (s *snapshotInstall) record() snapshotResumeRecord {
	return snapshotResumeRecord{
		FormatVersion: s.meta.FormatVersion,
		DatabaseID:    hex.EncodeToString(s.meta.DatabaseID[:]),
		StreamID:      s.meta.StreamID,
		Epoch:         s.meta.Epoch,
		BaselineSeq:   s.meta.BaselineSeq,
		PageSize:      s.meta.PageSize,
		Bytes:         s.meta.Bytes,
		Checksum:      hex.EncodeToString(s.meta.Checksum[:]),
		Lanes:         s.lanes,
		Received:      append([]uint64(nil), s.received...),
	}
}

// flushResumeLocked syncs the data of the snapshot and writes the resume
// record.
func (s *snapshotInstall) flushResumeLocked() error {
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("relay: sync %s: %w", s.path, err)
	}
	if err := writeJSONFile(s.resumePath, s.record()); err != nil {
		return err
	}
	s.flushed = s.written
	s.lastFlush = time.Now()
	return nil
}

// readResumeRecord reads the resume record of a snapshot.
func readResumeRecord(path string) (snapshotResumeRecord, error) {
	var rec snapshotResumeRecord
	b, err := os.ReadFile(path)
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(b, &rec); err != nil {
		return rec, err
	}
	if rec.Lanes < 1 || rec.Lanes > protocol.MaxSnapshotLanes {
		return rec, fmt.Errorf("relay: the resume record names %d lanes", rec.Lanes)
	}
	if len(rec.Received) != rec.Lanes {
		return rec, fmt.Errorf("relay: the resume record names %d lanes and %d counts", rec.Lanes, len(rec.Received))
	}
	if _, err := rec.meta(); err != nil {
		return rec, err
	}
	for lane, got := range rec.Received {
		start, end := protocol.LaneRange(rec.Bytes, uint8(lane), uint8(rec.Lanes))
		if got > end-start {
			return rec, fmt.Errorf("relay: the lane %d of the resume record holds %d bytes, its range is %d bytes", lane, got, end-start)
		}
	}
	return rec, nil
}

// meta returns the manifest of the resume record.
func (r snapshotResumeRecord) meta() (protocol.SnapshotMeta, error) {
	var meta protocol.SnapshotMeta
	meta.FormatVersion = r.FormatVersion
	dbID, err := hex.DecodeString(r.DatabaseID)
	if err != nil || len(dbID) != len(meta.DatabaseID) {
		return meta, errors.New("relay: the resume record names no database ID")
	}
	copy(meta.DatabaseID[:], dbID)
	meta.StreamID = r.StreamID
	meta.Epoch = r.Epoch
	meta.BaselineSeq = r.BaselineSeq
	meta.PageSize = r.PageSize
	meta.Bytes = r.Bytes
	checksum, err := hex.DecodeString(r.Checksum)
	if err != nil || len(checksum) != len(meta.Checksum) {
		return meta, errors.New("relay: the resume record names no checksum")
	}
	copy(meta.Checksum[:], checksum)
	return meta, nil
}

// diskResumeLocked reads the partial snapshot that is on the disk.
//
// The caller holds the lock of the installer. The record is trusted only
// when the file next to it can hold the prefixes the record names: a lane
// that holds no bytes does not extend the file to the start of its range.
func (i *Installer) diskResumeLocked() (protocol.SnapshotResume, snapshotResumeRecord, bool) {
	var resume protocol.SnapshotResume
	path := i.dbPath + ".new"
	rec, err := readResumeRecord(path + ".resume")
	if err != nil {
		return resume, rec, false
	}
	meta, err := rec.meta()
	if err != nil {
		return resume, rec, false
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return resume, rec, false
	}
	if uint64(info.Size()) > meta.Bytes {
		return resume, rec, false
	}
	var maxEnd uint64
	for lane, got := range rec.Received {
		if got == 0 {
			continue
		}
		start, _ := protocol.LaneRange(meta.Bytes, uint8(lane), uint8(rec.Lanes))
		if start+got > maxEnd {
			maxEnd = start + got
		}
	}
	if uint64(info.Size()) < maxEnd {
		return resume, rec, false
	}
	return protocol.SnapshotResume{
		Meta:     meta,
		Lanes:    rec.Lanes,
		Received: append([]uint64(nil), rec.Received...),
	}, rec, true
}

// CommitSnapshot finishes the installation of a snapshot.
//
// The file of the snapshot is checked against the manifest: every lane has
// to hold its whole range, the size has to match, the page size has to divide
// the file and the checksum of the whole file has to match. The state of the
// relay is written before the file replaces the database and after it, so
// that a relay that was killed during the installation knows what it holds.
func (i *Installer) CommitSnapshot(ctx context.Context) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	s := i.snap
	if s == nil {
		return errors.New("relay: no snapshot was received")
	}
	i.snap = nil
	defer func() { _ = s.file.Close() }()

	remove := func() {
		_ = os.Remove(s.path)
		_ = os.Remove(s.resumePath)
	}
	for lane, r := range s.ranges {
		if s.received[lane] != r.end-r.start {
			remove()
			return fmt.Errorf("relay: the lane %d of the snapshot holds %d bytes, its range is %d bytes", lane, s.received[lane], r.end-r.start)
		}
	}
	if s.meta.PageSize == 0 {
		remove()
		return fmt.Errorf("relay: the manifest of the snapshot names no page size")
	}
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("relay: stat %s: %w", s.path, err)
	}
	if uint64(info.Size()) != s.meta.Bytes {
		remove()
		return fmt.Errorf("relay: the snapshot holds %d bytes, the manifest says %d", info.Size(), s.meta.Bytes)
	}
	if info.Size()%int64(s.meta.PageSize) != 0 {
		remove()
		return fmt.Errorf("relay: the snapshot is %d bytes long, the page size is %d", info.Size(), s.meta.PageSize)
	}
	sum, err := fileChecksum(s.path)
	if err != nil {
		return err
	}
	if !bytes.Equal(sum, s.meta.Checksum[:]) {
		remove()
		return errors.New("relay: the checksum of the snapshot does not match the manifest")
	}
	if i.opts.Prepare != nil {
		if err := i.opts.Prepare(s.file, s.meta); err != nil {
			remove()
			return err
		}
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("relay: sync %s: %w", s.path, err)
	}
	if i.opts.Verify {
		if err := checkIntegrity(s.path); err != nil {
			remove()
			return err
		}
	}
	// The state holds the checksum of the file that is installed. The role
	// of the relay may have changed the header of the file after the
	// checksum of the manifest was verified, the file on the disk is not
	// the file the manifest describes.
	sum, err = fileChecksum(s.path)
	if err != nil {
		return err
	}

	// The state of the relay is written before the file replaces the
	// database: a relay that was killed during the installation finds the
	// state and finishes it.
	common := i.state.Shared()
	common.Phase = PhaseInstalling
	common.StreamID = s.meta.StreamID
	common.Epoch = s.meta.Epoch
	common.AppliedSeq = s.meta.BaselineSeq
	common.PageSize = s.meta.PageSize
	common.SnapshotBytes = s.meta.Bytes
	common.SnapshotSHA256 = hex.EncodeToString(sum)
	if err := WriteState(i.statePath, i.state); err != nil {
		return err
	}
	if i.opts.Cleanup != nil {
		if err := i.opts.Cleanup(); err != nil {
			return err
		}
	}
	if err := os.Rename(s.path, i.dbPath); err != nil {
		return fmt.Errorf("relay: install the snapshot: %w", err)
	}
	_ = os.Remove(s.resumePath)
	if err := SyncDir(i.dir); err != nil {
		return err
	}
	common.Phase = PhaseReady
	return WriteState(i.statePath, i.state)
}

// Abort throws the snapshot that is on its way away.
//
// The temporary file and the resume record of the snapshot are removed. The
// relay keeps the baseline it holds.
func (i *Installer) Abort() {
	i.mu.Lock()
	defer i.mu.Unlock()
	s := i.snap
	if s == nil {
		return
	}
	i.snap = nil
	_ = s.file.Close()
	_ = os.Remove(s.path)
	_ = os.Remove(s.resumePath)
}

// DiscardSnapshot removes the partial snapshot and its resume record.
//
// The plain installer removes both files whether a snapshot is active or
// not: the peer throws a download away when its identity does not match the
// snapshot of the source.
func (i *Installer) DiscardSnapshot() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if s := i.snap; s != nil {
		i.snap = nil
		_ = s.file.Close()
	}
	path := i.dbPath + ".new"
	for _, p := range []string{path, path + ".resume"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("relay: remove %s: %w", p, err)
		}
	}
	return nil
}

// Recover finishes an installation that was interrupted.
//
// The state of the relay is the memory of the installation: it says that a
// snapshot was on its way. The temporary file of the snapshot is the new
// database when it is still there, the database is the new one when the
// temporary file is gone.
//
// A relay that was not installing keeps a partial snapshot that has a valid
// resume record: the peer continues the download the next time it connects.
func (i *Installer) Recover() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	common := i.state.Shared()
	if common.Phase != PhaseInstalling {
		if _, _, ok := i.diskResumeLocked(); !ok {
			// The temporary file of an installation that was not started
			// is left over, it is not a database.
			_ = os.Remove(i.dbPath + ".new")
			_ = os.Remove(i.dbPath + ".new.resume")
		}
		return nil
	}
	tmp := i.dbPath + ".new"
	if _, err := os.Stat(tmp); err == nil {
		// The rename did not happen, the temporary file is the new
		// database. The files that belong to the old database are removed
		// first: they would be read with the new baseline.
		if i.opts.Cleanup != nil {
			if err := i.opts.Cleanup(); err != nil {
				return err
			}
		}
		if err := os.Rename(tmp, i.dbPath); err != nil {
			return fmt.Errorf("relay: install the snapshot: %w", err)
		}
		_ = os.Remove(tmp + ".resume")
		if err := SyncDir(i.dir); err != nil {
			return err
		}
		common.Phase = PhaseReady
		return WriteState(i.statePath, i.state)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("relay: stat %s: %w", tmp, err)
	}
	// The rename happened, the database is the new one. Its checksum has to
	// match the state, otherwise the installation did not finish.
	sum, err := fileChecksum(i.dbPath)
	if err != nil {
		return err
	}
	if hex.EncodeToString(sum) != common.SnapshotSHA256 {
		return fmt.Errorf("%w: the installation did not finish", ErrSnapshotRequired)
	}
	_ = os.Remove(tmp + ".resume")
	common.Phase = PhaseReady
	return WriteState(i.statePath, i.state)
}

// snapshotWriter writes the bytes of a snapshot into the temporary file.
type snapshotWriter struct {
	inst *Installer
	snap *snapshotInstall
}

// WriteAt writes a part of the file of the snapshot at its offset.
//
// The ranges of the lanes do not overlap. The write has to continue the
// prefix of every lane it touches: a gap or an overlap is refused.
func (w *snapshotWriter) WriteAt(p []byte, off int64) (int, error) {
	w.inst.mu.Lock()
	defer w.inst.mu.Unlock()
	if w.inst.snap != w.snap || w.snap == nil {
		return 0, errors.New("relay: the snapshot is not open")
	}
	s := w.snap
	if off < 0 {
		return 0, fmt.Errorf("relay: the offset %d of the snapshot is negative", off)
	}
	pos := uint64(off)
	if pos > s.meta.Bytes || uint64(len(p)) > s.meta.Bytes-pos {
		return 0, fmt.Errorf("relay: the snapshot holds more than %d bytes", s.meta.Bytes)
	}
	if len(p) == 0 {
		return 0, nil
	}
	end := pos + uint64(len(p))
	type segment struct {
		lane   int
		start  uint64
		length uint64
	}
	var segments []segment
	var covered uint64
	for lane, r := range s.ranges {
		if r.end <= pos || r.start >= end {
			continue
		}
		from := pos
		if r.start > from {
			from = r.start
		}
		to := end
		if r.end < to {
			to = r.end
		}
		if from >= to {
			continue
		}
		if expected := r.start + s.received[lane]; from != expected {
			return 0, fmt.Errorf("relay: the lane %d expects the offset %d, got %d", lane, expected, from)
		}
		segments = append(segments, segment{lane: lane, start: from, length: to - from})
		covered += to - from
	}
	if covered != uint64(len(p)) {
		return 0, errors.New("relay: the write spans no range of the snapshot")
	}
	n, err := s.file.WriteAt(p, off)
	if err != nil {
		return n, err
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	for _, seg := range segments {
		s.received[seg.lane] += seg.length
	}
	s.written += uint64(n)
	if s.written-s.flushed >= snapshotFlushBytes || time.Since(s.lastFlush) >= snapshotFlushInterval {
		if err := s.flushResumeLocked(); err != nil {
			// The write is not accepted: the bytes are written again from
			// the offset the resume state names.
			for _, seg := range segments {
				s.received[seg.lane] -= seg.length
			}
			s.written -= uint64(n)
			return 0, err
		}
	}
	return n, nil
}

// Received returns the number of bytes every lane holds.
func (w *snapshotWriter) Received() []uint64 {
	w.inst.mu.Lock()
	defer w.inst.mu.Unlock()
	if w.snap == nil {
		return nil
	}
	return append([]uint64(nil), w.snap.received...)
}

// fileChecksum returns the SHA-256 of a file.
func fileChecksum(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("relay: open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, fmt.Errorf("relay: read %s: %w", path, err)
	}
	return h.Sum(nil), nil
}

// writeJSONFile writes a JSON file atomically.
//
// The file is written to a temporary file in the same directory and renamed
// over the target, so that a reader of the target never sees half a file.
// The file and the directory are synced.
func writeJSONFile(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("relay: encode %s: %w", path, err)
	}
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return fmt.Errorf("relay: create a temporary file: %w", err)
	}
	tmp := file.Name()
	defer func() { _ = os.Remove(tmp) }()
	if _, err := file.Write(b); err != nil {
		_ = file.Close()
		return fmt.Errorf("relay: write %s: %w", tmp, err)
	}
	if err := file.Chmod(0o644); err != nil {
		_ = file.Close()
		return fmt.Errorf("relay: write %s: %w", tmp, err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("relay: sync %s: %w", tmp, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("relay: close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("relay: replace %s: %w", path, err)
	}
	return SyncDir(dir)
}

// checkIntegrity verifies that a file is a valid database.
func checkIntegrity(path string) error {
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&immutable=1")
	if err != nil {
		return fmt.Errorf("relay: open the database: %w", err)
	}
	defer func() { _ = db.Close() }()
	var result string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&result); err != nil {
		return fmt.Errorf("relay: integrity_check: %w", err)
	}
	if result != "ok" {
		return fmt.Errorf("relay: integrity_check reported %q", result)
	}
	return nil
}
