package backup

import (
	"github.com/cnlangzi/sqlite-relay/relay"
)

// The phases of a backup. They are the phases of a relay.
const (
	PhaseEmpty      = relay.PhaseEmpty
	PhaseInstalling = relay.PhaseInstalling
	PhaseReady      = relay.PhaseReady
)

// The stages of a pending baseline. The baseline is installed when it is
// verified and its increments are replayed into the database.
const (
	// StageDownloading means that the snapshot is being downloaded.
	StageDownloading = "downloading"
	// StageSealed means that the snapshot is complete on the disk and waits
	// for its verification.
	StageSealed = "sealed"
	// StageVerifying means that the snapshot is verified while the
	// increments of the stream are staged.
	StageVerifying = "verifying"
	// StageAssembling means that the snapshot was promoted to the database
	// and the staged increments are replayed into it.
	StageAssembling = "assembling"
)

// pendingState holds the identity and the progress of a pending baseline.
//
// The fields identify the baseline together with the database and the stream
// of relay.Common. A staging log is valid only for the baseline it belongs
// to: a mismatch discards the pending baseline.
type pendingState struct {
	// Stage is the stage of the pending baseline.
	Stage string `json:"stage"`
	// StreamID is the number of the stream of the baseline.
	StreamID uint64 `json:"streamID"`
	// Epoch is the generation of the stream of the baseline.
	Epoch uint64 `json:"epoch"`
	// BaselineSeq is the sequence number of the baseline.
	BaselineSeq uint64 `json:"baselineSeq"`
	// PageSize is the size of the pages of the snapshot.
	PageSize uint32 `json:"pageSize"`
	// SnapshotBytes is the size of the snapshot file.
	SnapshotBytes uint64 `json:"snapshotBytes"`
	// Checksum is the checksum of the downloaded snapshot file.
	Checksum string `json:"checksum"`
	// ChecksumVerified reports that the checksum of the downloaded file
	// matched the manifest before the file was prepared.
	ChecksumVerified bool `json:"checksumVerified,omitempty"`
	// PreparedChecksum is the checksum of the temporary file after it was
	// prepared.
	PreparedChecksum string `json:"preparedChecksum,omitempty"`
	// StagedSeq is the highest sequence number that is durable in the
	// staging log.
	StagedSeq uint64 `json:"stagedSeq"`
	// StagingBytes is the size of the staging log.
	StagingBytes uint64 `json:"stagingBytes,omitempty"`
}

// state is the content of the state file of a backup.
//
// The fields that every role of a relay shares live in relay.Common. The
// backup adds the state of the pause and of a pending baseline to them.
type state struct {
	relay.Common
	// Paused reports that the backup does not touch its database. The
	// database belongs to the business until the backup is resumed.
	Paused bool `json:"paused"`
	// Pending holds the identity and the progress of a pending baseline. It
	// is nil while the backup has no pending baseline.
	Pending *pendingState `json:"pending,omitempty"`
	// NeedsSnapshot reports that the backup abandoned its baseline and has
	// to take a new one.
	NeedsSnapshot bool `json:"needsSnapshot,omitempty"`
}

// newState returns the state of a backup that has no baseline yet.
func newState(databaseID string, streamID uint64, dbPath string) *state {
	return &state{
		Common: relay.Common{
			Version:    relay.Version,
			Phase:      relay.PhaseEmpty,
			DatabaseID: databaseID,
			StreamID:   streamID,
			DBPath:     dbPath,
		},
	}
}

// writeState writes the state file of a backup.
func writeState(path string, st *state) error {
	return relay.WriteState(path, st)
}
