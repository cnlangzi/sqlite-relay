package relay

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// Version is the version of the format of the state file.
const Version = 1

// Phase is the phase of a relay.
type Phase string

const (
	// PhaseEmpty means that the relay has no baseline yet. It holds no
	// database and it cannot apply the increments of the chain.
	PhaseEmpty Phase = "empty"
	// PhaseInstalling means that a snapshot is on its way to the relay. The
	// database of the relay is the old one until the installation is
	// finished.
	PhaseInstalling Phase = "installing"
	// PhaseReady means that the relay has a baseline and that it applies
	// the increments of the chain to it.
	PhaseReady Phase = "ready"
)

// Common holds the fields that every role of a relay shares.
//
// The roles of a relay add the fields they need to a struct that embeds
// Common. The state file of a role is that struct.
type Common struct {
	// Version is the version of the format of the state file.
	Version int `json:"version"`
	// Phase is the phase of the relay.
	Phase Phase `json:"phase"`
	// DatabaseID is the name of the database the relay holds.
	DatabaseID string `json:"databaseID"`
	// StreamID is the number of the stream the relay belongs to.
	StreamID uint64 `json:"streamID"`
	// Epoch is the generation of the chain the relay is part of.
	Epoch uint64 `json:"epoch"`
	// AppliedSeq is the sequence number the relay applied and persisted.
	AppliedSeq uint64 `json:"appliedSeq"`
	// PageSize is the size of the pages of the database.
	PageSize uint32 `json:"pageSize"`
	// DBPath is the path of the file of the database.
	DBPath string `json:"dbPath"`
	// SnapshotBytes is the size of the snapshot of the baseline.
	SnapshotBytes uint64 `json:"snapshotBytes"`
	// SnapshotSHA256 is the checksum of the snapshot of the baseline.
	SnapshotSHA256 string `json:"snapshotSHA256"`
}

// Shared returns the fields that every role of a relay shares.
func (c *Common) Shared() *Common {
	return c
}

// State is the state file of a role of a relay.
//
// The state file is the memory of the relay: it names the database the
// relay holds, the generation of the chain it is part of and the sequence
// number it applied and persisted.
type State interface {
	// Shared returns the fields that every role of a relay shares.
	Shared() *Common
}

// ReadState reads the state file of a relay into st.
//
// It reports whether the state file exists. A state file that does not
// exist is not an error: st is left alone and the relay has no baseline
// yet. A state file that cannot be parsed is an error: the relay does not
// know what it holds and it may not overwrite it.
func ReadState(path string, st State) (bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("relay: read the state: %w", err)
	}
	if err := json.Unmarshal(b, st); err != nil {
		return false, fmt.Errorf("relay: the state file is malformed: %w", err)
	}
	if st.Shared().Version != Version {
		return false, fmt.Errorf("relay: the state file has the version %d, want %d", st.Shared().Version, Version)
	}
	return true, nil
}

// WriteState writes the state file of a relay.
//
// The file is written to a temporary file in the same directory and renamed
// over the target, so that a reader of the target never sees half a file.
// The file and the directory are synced.
func WriteState(path string, st State) error {
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("relay: encode the state: %w", err)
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

// SyncDir syncs a directory.
//
// The rename of a file is durable when the directory that holds it is
// synced.
func SyncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("relay: open %s: %w", path, err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("relay: sync %s: %w", path, err)
	}
	return nil
}
