// Package cli holds the plumbing that the programs of the relay share.
//
// The programs of the relay are thin: they read the settings of the
// deployment, they open the peer of their role and they run it. The flags
// that name the deployment are bound here, so that the cold backup and the
// replica name the source, the token and the stream in the same way.
//
// The status of a program is written into a file below the directory of its
// role. It is a live snapshot: it shows the state of the role and it does
// not have to survive a crash.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// statusName is the name of the file that holds the status of a program.
const statusName = "status.json"

// statusInterval is the time between two writes of the status.
const statusInterval = time.Second

// DefaultSnapshotLanes is the number of the lanes of a snapshot download.
const DefaultSnapshotLanes = 8

// Flags holds the settings that the programs of the relay share.
type Flags struct {
	// Root is the directory of the role of the program. The database of the
	// role, its state and the status of the program live below it.
	Root string
	// Token is the path of the file that holds the shared token.
	Token string
	// Database is the name of the database of the deployment. It is the
	// identity of the stream.
	Database string
	// Stream is the number of the stream of the deployment.
	Stream uint64
	// PeerID is the name of the peer of the program. The source tells the
	// peers of a deployment apart by it.
	PeerID string
	// Addr is the address of the source of the deployment.
	Addr string
	// SnapshotLanes is the number of the connections the peer uses to
	// download a snapshot.
	SnapshotLanes int
}

// Bind binds the flags of the deployment to the flag set.
func (f *Flags) Bind(fs *flag.FlagSet) {
	fs.StringVar(&f.Root, "root", "", "the directory of the role of this program")
	fs.StringVar(&f.Token, "token", "", "the path of the file that holds the shared token")
	fs.StringVar(&f.Database, "database", "", "the name of the database of the deployment")
	fs.Uint64Var(&f.Stream, "stream", 0, "the number of the stream of the deployment")
	fs.StringVar(&f.PeerID, "peer-id", "", "the name of this peer")
	fs.StringVar(&f.Addr, "addr", "", "the address of the source of the deployment")
	fs.IntVar(&f.SnapshotLanes, "snapshot-lanes", DefaultSnapshotLanes, "the number of the connections used to download a snapshot")
}

// Check reports the settings that have no default.
func (f Flags) Check() error {
	switch {
	case f.Root == "":
		return errors.New("the root directory is empty")
	case f.Token == "":
		return errors.New("the path of the token file is empty")
	case f.Database == "":
		return errors.New("the name of the database is empty")
	case f.PeerID == "":
		return errors.New("the name of the peer is empty")
	case f.Addr == "":
		return errors.New("the address of the source is empty")
	case f.SnapshotLanes < 1 || f.SnapshotLanes > protocol.MaxSnapshotLanes:
		return fmt.Errorf("the number of the snapshot lanes is %d, want between 1 and %d", f.SnapshotLanes, protocol.MaxSnapshotLanes)
	}
	return nil
}

// Protocol returns the settings of the connection to the source.
func (f Flags) Protocol() protocol.Config {
	lanes := f.SnapshotLanes
	if lanes == 0 {
		lanes = DefaultSnapshotLanes
	}
	return protocol.Config{
		TokenFile:     f.Token,
		DatabaseID:    f.Database,
		StreamID:      f.Stream,
		PeerID:        f.PeerID,
		SnapshotLanes: lanes,
	}
}

// StatusPath returns the path of the file that holds the status of the peer
// of a deployment.
//
// The directory of the peer holds its database, its state and its status.
func StatusPath(root, database string) string {
	return filepath.Join(root, database, statusName)
}

// Report writes the status of a role into the file of the program.
//
// The status is written when the program starts and every interval after
// that. A failure that is not the failure of the last round is logged. The
// name of the program is the prefix of the lines of the log. The run ends
// when the context is done.
func Report[T any](ctx context.Context, path, name string, stats func() T, failure func(T) string) {
	ticker := time.NewTicker(statusInterval)
	defer ticker.Stop()
	last := ""
	for {
		st := stats()
		if err := WriteStatus(path, st); err != nil {
			Logf("%s: write the status: %v", name, err)
		}
		msg := failure(st)
		switch {
		case msg == "" && last != "":
			// The failure is over: the log says that the relay works again.
			last = ""
			Logf("%s: the relay recovered", name)
		case msg != "" && msg != last:
			last = msg
			Logf("%s: the relay failed: %s", name, msg)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// WriteStatus writes the status of a program into its file.
//
// The file is written to a temporary file and renamed over the target: a
// reader of the status never sees half a file.
func WriteStatus(path string, status any) error {
	b, err := json.MarshalIndent(status, "", "  ")
	if err != nil {
		return fmt.Errorf("cli: encode the status: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return fmt.Errorf("cli: write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cli: replace %s: %w", path, err)
	}
	return nil
}

// SnapshotProgressLogger returns a callback that logs the progress of a
// snapshot download of a role.
//
// The callback writes a line when the download starts, a line when it
// continues a partial snapshot, a line every ten seconds and a line when it
// ends. It writes nothing while no download is on its way.
func SnapshotProgressLogger(name string) func(protocol.SnapshotProgress) {
	var mu sync.Mutex
	active := false
	return func(p protocol.SnapshotProgress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Active {
			if !active {
				active = true
				if p.Resumed > 0 {
					Logf("%s: snapshot download resumed: resumed=%d received=%d total=%d rate=%.0fB/s eta=%s lanes=%d", name, p.Resumed, p.Received, p.Total, p.Rate, p.ETA.Round(time.Millisecond), p.Lanes)
				} else {
					Logf("%s: snapshot download started: received=%d total=%d rate=%.0fB/s eta=%s lanes=%d", name, p.Received, p.Total, p.Rate, p.ETA.Round(time.Millisecond), p.Lanes)
				}
				return
			}
			Logf("%s: snapshot download: received=%d total=%d rate=%.0fB/s eta=%s lanes=%d", name, p.Received, p.Total, p.Rate, p.ETA.Round(time.Millisecond), p.Lanes)
			return
		}
		if !active {
			return
		}
		active = false
		Logf("%s: snapshot download finished: received=%d total=%d rate=%.0fB/s eta=%s lanes=%d", name, p.Received, p.Total, p.Rate, p.ETA.Round(time.Millisecond), p.Lanes)
	}
}

// Logf writes a line into the log of a program.
//
// The log goes to the standard error. The token of the deployment never
// appears in it: the programs log the state of their role and the failures
// of the connection.
func Logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}
