package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"

	"github.com/cnlangzi/sqlite-relay/protocol"

	_ "github.com/mattn/go-sqlite3"
)

// ErrSnapshotRequired reports that the relay has no baseline and that it
// needs a snapshot of the primary database.
var ErrSnapshotRequired = errors.New("relay: a snapshot is required")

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
// The installer is not safe for concurrent use: the protocol writes the
// bytes of the snapshot and commits it from one goroutine.
type Installer struct {
	dir       string
	dbPath    string
	statePath string

	// state is the state of the relay.
	state State
	// opts are the settings of the installation.
	opts Options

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

// snapshotInstall is a snapshot that is on its way to the relay.
type snapshotInstall struct {
	// file is the file that receives the bytes of the snapshot.
	file *os.File
	// path is the path of the file.
	path string
	// meta is the manifest of the snapshot.
	meta protocol.SnapshotMeta
	// hash is the checksum of the bytes that arrived.
	hash hash.Hash
	// bytes is the number of bytes that arrived.
	bytes uint64
}

// BeginSnapshot starts the installation of a snapshot.
//
// The bytes of the snapshot are written into a temporary file next to the
// database. The file replaces the database when the snapshot is committed.
func (i *Installer) BeginSnapshot(ctx context.Context, meta protocol.SnapshotMeta) (io.Writer, error) {
	if i.snap != nil {
		return nil, errors.New("relay: a snapshot is already on its way")
	}
	path := i.dbPath + ".new"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("relay: create %s: %w", path, err)
	}
	i.snap = &snapshotInstall{
		file: f,
		path: path,
		meta: meta,
		hash: sha256.New(),
	}
	return &snapshotWriter{inst: i}, nil
}

// CommitSnapshot finishes the installation of a snapshot.
//
// The file of the snapshot is checked against the manifest: the size and the
// checksum have to match. The state of the relay is written before the file
// replaces the database and after it, so that a relay that was killed
// during the installation knows what it holds.
func (i *Installer) CommitSnapshot(ctx context.Context) error {
	s := i.snap
	if s == nil {
		return errors.New("relay: no snapshot was received")
	}
	i.snap = nil
	defer func() { _ = s.file.Close() }()

	if s.bytes != s.meta.Bytes {
		_ = os.Remove(s.path)
		return fmt.Errorf("relay: the snapshot holds %d bytes, the manifest says %d", s.bytes, s.meta.Bytes)
	}
	if !bytes.Equal(s.hash.Sum(nil), s.meta.Checksum[:]) {
		_ = os.Remove(s.path)
		return errors.New("relay: the checksum of the snapshot does not match the manifest")
	}
	if s.meta.PageSize == 0 {
		_ = os.Remove(s.path)
		return fmt.Errorf("relay: the manifest of the snapshot names no page size")
	}
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("relay: stat %s: %w", s.path, err)
	}
	if info.Size()%int64(s.meta.PageSize) != 0 {
		_ = os.Remove(s.path)
		return fmt.Errorf("relay: the snapshot is %d bytes long, the page size is %d", info.Size(), s.meta.PageSize)
	}
	if i.opts.Prepare != nil {
		if err := i.opts.Prepare(s.file, s.meta); err != nil {
			_ = os.Remove(s.path)
			return err
		}
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("relay: sync %s: %w", s.path, err)
	}
	if i.opts.Verify {
		if err := checkIntegrity(s.path); err != nil {
			_ = os.Remove(s.path)
			return err
		}
	}
	// The state holds the checksum of the file that is installed. The role
	// of the relay may have changed the header of the file after the
	// checksum of the manifest was verified, the file on the disk is not
	// the file the manifest describes.
	sum, err := fileChecksum(s.path)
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
	if err := SyncDir(i.dir); err != nil {
		return err
	}
	common.Phase = PhaseReady
	return WriteState(i.statePath, i.state)
}

// Abort throws the snapshot that is on its way away.
//
// The temporary file of the snapshot is removed. The relay keeps the
// baseline it holds.
func (i *Installer) Abort() {
	s := i.snap
	if s == nil {
		return
	}
	i.snap = nil
	_ = s.file.Close()
	_ = os.Remove(s.path)
}

// Recover finishes an installation that was interrupted.
//
// The state of the relay is the memory of the installation: it says that a
// snapshot was on its way. The temporary file of the snapshot is the new
// database when it is still there, the database is the new one when the
// temporary file is gone.
func (i *Installer) Recover() error {
	common := i.state.Shared()
	if common.Phase != PhaseInstalling {
		// The temporary file of an installation that was not started is
		// left over, it is not a database.
		_ = os.Remove(i.dbPath + ".new")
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
	common.Phase = PhaseReady
	return WriteState(i.statePath, i.state)
}

// snapshotWriter writes the bytes of a snapshot into the temporary file.
type snapshotWriter struct {
	inst *Installer
}

// Write writes a part of the file of the snapshot.
func (w *snapshotWriter) Write(p []byte) (int, error) {
	s := w.inst.snap
	if s == nil {
		return 0, errors.New("relay: the snapshot is not open")
	}
	if s.bytes+uint64(len(p)) > s.meta.Bytes {
		return 0, fmt.Errorf("relay: the snapshot holds more than %d bytes", s.meta.Bytes)
	}
	n, err := s.file.Write(p)
	s.bytes += uint64(n)
	s.hash.Write(p[:n])
	return n, err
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
