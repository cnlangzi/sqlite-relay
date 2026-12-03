package slave

import (
	"github.com/cnlangzi/sqlite-relay/relay"
)

// state is the content of the state file of a replica.
//
// The fields that every role of a relay shares live in relay.Common. The
// replica adds the generation of its log to them.
type state struct {
	relay.Common
	// WALSalt1 and WALSalt2 identify the generation of the log of the
	// replica. The applier continues the log of that generation.
	WALSalt1 uint32 `json:"walSalt1"`
	WALSalt2 uint32 `json:"walSalt2"`
}

// newState returns the state of a replica that has no baseline yet.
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
