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

// state is the content of the state file of a backup.
//
// The fields that every role of a relay shares live in relay.Common. The
// backup adds the state of the pause to them.
type state struct {
	relay.Common
	// Paused reports that the backup does not touch its database. The
	// database belongs to the business until the backup is resumed.
	Paused bool `json:"paused"`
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
