// Package slave is the replica end of a relay.
//
// The replica is a read-only copy of the primary database of the source. It
// is a SQLite database in the write-ahead log mode: the applier writes the
// transactions of the stream into the log next to it and the business reads
// the replica while the relay writes to it. SQLite reads a transaction of
// the log as a whole, a reader never sees half a transaction.
//
// The replica asks for a snapshot when it has no baseline. The source sends
// the snapshot, the replica installs it and the increments of the stream that
// follow the baseline of the snapshot bring the replica up to date.
//
// A new baseline replaces the database of the replica and the log next to
// it. The readers of the replica have to open it again when that happens.
//
// The business opens the replica read-only. A connection that writes to the
// replica checkpoints the log when it closes and removes it: the increments
// of the stream would be lost. The applier notices that the database of the
// replica was written by another process and stops.
package slave

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/failure"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/relay"
)

// The kinds of the failures of a replica.
//
// A failure belongs to the operation it happened in: the failure is over when
// an operation of the same kind worked once.
type slaveKind int

const (
	// slaveSnapshot is the kind of the failures of the baseline.
	slaveSnapshot slaveKind = iota
)

// The names of the files of a replica.
const (
	// dbName is the name of the file of the replica database.
	dbName = "replica.db"
	// stateName is the name of the file of the state of the replica.
	stateName = "state.json"
)

// defaultCheckpointBytes is the size the log of the replica may grow to
// before the applier checkpoints it.
const defaultCheckpointBytes = 4 << 20

// Config configures the replica end of a relay.
type Config struct {
	// Root is the directory the replicas live in. Every database has its
	// own directory below it.
	Root string
	// Protocol holds the settings of the connection: the token file, the
	// name of the database, the number of the stream, the name of the peer
	// and the timeouts.
	Protocol protocol.Config
	// WALCheckpointBytes is the size the log of the replica may grow to
	// before the applier checkpoints it. It is 4 MB by default.
	WALCheckpointBytes int64
	// Verify checks the integrity of the replica before a snapshot is
	// installed. It is off by default.
	Verify bool
}

// Stats is a snapshot of the state of a replica.
type Stats struct {
	// AppliedSeq is the sequence number the replica applied and persisted.
	AppliedSeq uint64
	// Epoch is the generation of the stream the replica is part of.
	Epoch uint64
	// LastAck is the time of the last acknowledgement the replica sent.
	LastAck time.Time
	// Lag is the time since the last acknowledgement.
	Lag time.Duration
	// Connected reports that the replica is on the line with the source.
	Connected bool
	// Attempts is the number of the connections the replica opened since it
	// started.
	Attempts uint64
	// ApplyErrors is the number of the transactions that could not be
	// applied to the replica.
	ApplyErrors uint64
	// CorruptSegments is the number of the segments that did not hold what
	// they said.
	CorruptSegments uint64
	// LastError is the description of the failure that is not over yet. It is
	// empty while the replica has no such failure.
	LastError string
	// LastErrorAt is the time of the last failure of the replica or of its
	// connection. It stays when the failure is over and it may be later than
	// the failure that LastError names.
	LastErrorAt time.Time
	// LastSnapshot is the time of the last snapshot that was installed.
	LastSnapshot time.Time
	// LastSnapshotBytes is the size of the last snapshot that was
	// installed.
	LastSnapshotBytes int64
	// Snapshots is the number of the snapshots that were installed.
	Snapshots int
	// SnapshotRequired is the number of the times the replica asked for a
	// snapshot.
	SnapshotRequired int
	// SnapshotReason explains the last request for a snapshot.
	SnapshotReason string
	// Snapshot is the progress of the snapshot download of the replica.
	Snapshot protocol.SnapshotProgress
	// Checkpoints is the number of the checkpoints that were run.
	Checkpoints uint64
	// CheckpointBusy is the number of the checkpoints that were busy: a
	// reader of the replica held the log from being emptied.
	CheckpointBusy uint64
	// WALBytes is the size of the log of the replica.
	WALBytes int64
}

// Peer is the replica end of a relay.
//
// The peer owns the replica database, the log next to it, the state of the
// replica and the connection to the source. It applies the increments of the
// stream, it installs the snapshot that establishes the baseline and it
// checkpoints the log so that it does not grow for ever.
type Peer struct {
	cfg Config
	dir string
	app *applier
	// runner is the connection to the source.
	runner *relay.Runner

	mu sync.Mutex
	// failures holds the failures of the replica that are not over yet.
	failures failure.Tracker[slaveKind]
	// snapshotRequired is the number of the times the replica asked for a
	// snapshot.
	snapshotRequired int
	// snapshotReason explains the last request for a snapshot.
	snapshotReason string
}

// Open opens the replica of a database.
//
// The directory of the replica is created when it does not exist. The state
// of the replica is read and an installation that was interrupted is
// finished: the replica holds either the old database or the new one, never
// half a file.
//
// A replica without a baseline asks for a snapshot when it connects.
func Open(ctx context.Context, cfg Config) (*Peer, error) {
	if cfg.Root == "" {
		return nil, errors.New("slave: the root directory is empty")
	}
	if cfg.Protocol.DatabaseID == "" {
		return nil, errors.New("slave: the database ID is empty")
	}
	if cfg.Protocol.Mode == protocol.ModeFull {
		return nil, errors.New("slave: the replica does not support the full mode, it serves the increments of the stream")
	}
	dir := filepath.Join(cfg.Root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("slave: create %s: %w", dir, err)
	}
	dbPath := filepath.Join(dir, dbName)
	statePath := filepath.Join(dir, stateName)

	st := newState(cfg.Protocol.DatabaseID, cfg.Protocol.StreamID, dbPath)
	if err := relay.ReadState(statePath, st); err != nil {
		return nil, err
	}
	if st.DatabaseID != "" && st.DatabaseID != cfg.Protocol.DatabaseID {
		return nil, fmt.Errorf("slave: the directory holds the replica of the database %q", st.DatabaseID)
	}

	app, err := openApplier(cfg, dir, dbPath, statePath, st)
	if err != nil {
		return nil, err
	}
	p := &Peer{cfg: cfg, dir: dir, app: app}
	app.onInstalled = p.snapshotInstalled
	runner, err := relay.NewRunner(cfg.Protocol, app, p.requireSnapshot)
	if err != nil {
		return nil, err
	}
	p.runner = runner
	return p, nil
}

// openApplier opens the applier of a replica.
//
// An installation that was interrupted is finished: the replica holds either
// the old database or the new one, never half a file. The log of the replica
// and the connection to it are opened when the replica has a baseline.
func openApplier(cfg Config, dir, dbPath, statePath string, st *state) (*applier, error) {
	if cfg.WALCheckpointBytes <= 0 {
		cfg.WALCheckpointBytes = defaultCheckpointBytes
	}
	app := &applier{
		dir:             dir,
		dbPath:          dbPath,
		walPath:         dbPath + "-wal",
		shmPath:         dbPath + "-shm",
		statePath:       statePath,
		checkpointBytes: cfg.WALCheckpointBytes,
		st:              st,
		applied:         st.AppliedSeq,
		pending:         st.AppliedSeq,
	}
	app.installer = relay.NewInstaller(dir, dbPath, statePath, st, relay.Options{
		Prepare: app.prepareSnapshot,
		Cleanup: app.cleanup,
		Verify:  cfg.Verify,
	})
	if err := app.installer.Recover(); err != nil {
		return nil, err
	}
	if st.Phase == relay.PhaseReady {
		// The log on the disk has to be the log that the state names.
		if err := app.checkGeneration(); err != nil {
			return nil, err
		}
		if err := app.openLog(); err != nil {
			return nil, err
		}
		if err := app.openDB(); err != nil {
			return nil, err
		}
	}
	return app, nil
}

// Run dials the source and applies the increments it pushes.
//
// The run ends when the context is done. A stream that is not continuous any
// more does not end the run: the replica asks for a new snapshot and it
// opens the connection again.
func (p *Peer) Run(ctx context.Context, addr string) error {
	return p.runner.Run(ctx, addr)
}

// Stats returns a snapshot of the state of the replica.
func (p *Peer) Stats() Stats {
	p.mu.Lock()
	st := Stats{
		Epoch:            p.app.Epoch(),
		LastAck:          p.runner.LastAck(),
		Connected:        p.runner.Connected(),
		Attempts:         p.runner.Attempts(),
		CorruptSegments:  p.runner.CorruptSegments(),
		SnapshotRequired: p.snapshotRequired,
		SnapshotReason:   p.snapshotReason,
	}
	p.mu.Unlock()

	// The failure of the replica itself comes first: the connection failure
	// of the runner is reported when the replica has none.
	if entry, ok := p.failures.Current(); ok {
		st.LastError = entry.Err.Error()
	}
	st.LastErrorAt = p.failures.LastAt()
	if err := p.runner.LastError(); err != nil {
		if st.LastError == "" {
			st.LastError = err.Error()
		}
		if at := p.runner.LastErrorAt(); at.After(st.LastErrorAt) {
			st.LastErrorAt = at
		}
	}

	st.LastSnapshot, st.LastSnapshotBytes, st.Snapshots = p.app.snapshotStats()
	st.Snapshot = p.runner.SnapshotProgress()
	st.ApplyErrors = p.app.applyErrorCount()
	st.Checkpoints, st.CheckpointBusy = p.app.checkpointStats()
	st.WALBytes = p.app.logSize()
	applied, err := p.app.AppliedSeq(context.Background())
	if err == nil {
		st.AppliedSeq = applied
	}
	if !st.LastAck.IsZero() {
		st.Lag = time.Since(st.LastAck)
	}
	return st
}

// requireSnapshot tells the applier that its baseline is not valid any more.
//
// The stream of the source is not continuous any more, only a new snapshot
// brings the replica back.
func (p *Peer) requireSnapshot(err error) {
	p.mu.Lock()
	p.snapshotRequired++
	p.snapshotReason = err.Error()
	p.mu.Unlock()
	p.fail(slaveSnapshot, err)
	p.app.requireSnapshot()
}

// snapshotInstalled ends the failure of the baseline: the replica holds a new
// one.
func (p *Peer) snapshotInstalled() {
	p.heal(slaveSnapshot)
}

// fail remembers a failure of the replica.
//
// The kind names the operation the failure belongs to: the failure is over
// when an operation of that kind worked.
func (p *Peer) fail(kind slaveKind, err error) {
	p.failures.Fail(kind, err)
}

// heal ends the failure of the kind: an operation of that kind worked.
func (p *Peer) heal(kind slaveKind) {
	p.failures.Heal(kind)
}
