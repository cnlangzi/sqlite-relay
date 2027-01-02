// Package backup is the backup end of a relay.
//
// The backup owns the backup database: a plain SQLite file that holds a copy
// of the primary database of the source. While the backup is in sync the
// relay holds the file to itself. It writes the pages of the transactions
// of the stream into the file, it does not open the file with SQLite and it
// leaves no -wal and no -shm file behind.
//
// The backup asks for a snapshot when it has no baseline. The source sends
// the snapshot, the backup installs it and the increments of the stream that
// follow the baseline of the snapshot bring the backup up to date.
//
// The backup can be paused. A paused backup does not touch its database any
// more, so that a business program may read it while the backup serves.
package backup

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

// The kinds of the failures of a backup.
//
// A failure belongs to the operation it happened in: the failure is over when
// an operation of the same kind worked once.
type backupKind int

const (
	// backupPause is the kind of the failures of the pause and of the resume.
	backupPause backupKind = iota
	// backupSnapshot is the kind of the failures of the baseline.
	backupSnapshot
)

// The names of the files of a backup.
const (
	// dbName is the name of the file of the backup database.
	dbName = "backup.db"
	// stateName is the name of the file of the state of the backup.
	stateName = "state.json"
)

// The states of a backup.
const (
	// StateSyncing means that the backup applies the increments of the
	// stream.
	StateSyncing = "syncing"
	// StatePaused means that the backup does not touch its database.
	StatePaused = "paused"
)

// Config configures the backup end of a relay.
type Config struct {
	// Root is the directory the backups live in. Every database has its
	// own directory below it.
	Root string
	// Protocol holds the settings of the connection: the token file, the
	// name of the database, the number of the stream, the name of the
	// peer and the timeouts.
	Protocol protocol.Config
	// Verify checks the integrity of the backup database before a
	// snapshot is installed. It is off by default.
	Verify bool
	// CheckIntegrity checks the integrity of a snapshot file at path. It is
	// nil by default: PRAGMA integrity_check runs when Verify is set.
	CheckIntegrity func(ctx context.Context, path string) error
}

// Stats is a snapshot of the state of a backup.
type Stats struct {
	// State is the state of the backup: syncing or paused.
	State string
	// Mode is the mode of the backup: incremental or full. A backup in the
	// full mode holds a copy of the primary database and not the increments
	// of the stream.
	Mode string
	// AppliedSeq is the sequence number the backup applied and persisted
	// in its database.
	AppliedSeq uint64
	// StagedSeq is the highest sequence number that is durable in the
	// staging log of a pending baseline. It is zero when no baseline is
	// pending.
	StagedSeq uint64
	// StagingBytes is the size of the staging log of a pending baseline.
	StagingBytes uint64
	// InstallStage is the stage of the snapshot installation: downloading,
	// sealed, verifying or assembling. It is empty when no snapshot is on
	// its way.
	InstallStage string
	// Verifying reports that the sealed snapshot is checked in the
	// background.
	Verifying bool
	// VerifyError reports the reason the last verification or assembly of
	// a baseline failed. It is empty while no such failure happened.
	VerifyError string
	// Epoch is the generation of the stream the backup is part of.
	Epoch uint64
	// LastAck is the time of the last acknowledgement the backup sent.
	LastAck time.Time
	// Lag is the time since the last acknowledgement.
	Lag time.Duration
	// Connected reports that the backup is on the line with the source.
	Connected bool
	// Attempts is the number of the connections the backup opened since it
	// started.
	Attempts uint64
	// ApplyErrors is the number of the transactions that could not be
	// applied to the backup database.
	ApplyErrors uint64
	// CorruptSegments is the number of the segments that did not hold what
	// they said.
	CorruptSegments uint64
	// LastError is the description of the failure that is not over yet. It is
	// empty while the backup has no such failure.
	LastError string
	// LastErrorAt is the time of the last failure of the backup or of its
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
	// SnapshotRequired is the number of the times the backup asked for a
	// snapshot.
	SnapshotRequired int
	// SnapshotReason explains the last request for a snapshot.
	SnapshotReason string
	// Snapshot is the progress of the snapshot download of the backup.
	Snapshot protocol.SnapshotProgress
}

// Peer is the backup end of a relay.
//
// The peer owns the backup database, the state of the backup and the
// connection to the source. It applies the increments of the stream, it
// installs the snapshot that establishes the baseline and it pauses the
// backup so that a business program may read the backup database.
type Peer struct {
	cfg Config
	dir string
	app *applier
	// runner is the connection to the source.
	runner *relay.Runner

	mu sync.Mutex
	// paused reports that the backup does not touch its database.
	paused bool
	// failures holds the failures of the backup that are not over yet.
	failures failure.Tracker[backupKind]
	// snapshotRequired is the number of the times the backup asked for a
	// snapshot.
	snapshotRequired int
	// snapshotReason explains the last request for a snapshot.
	snapshotReason string
}

// Open opens the backup of a database.
//
// The directory of the backup is created when it does not exist. The state
// of the backup is read and an installation that was interrupted is
// finished: the backup holds either the old database or the new one, never
// half a file.
//
// A backup without a baseline asks for a snapshot when it connects.
func Open(ctx context.Context, cfg Config) (*Peer, error) {
	if cfg.Root == "" {
		return nil, errors.New("backup: the root directory is empty")
	}
	if cfg.Protocol.DatabaseID == "" {
		return nil, errors.New("backup: the database ID is empty")
	}
	dir := filepath.Join(cfg.Root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("backup: create %s: %w", dir, err)
	}
	dbPath := filepath.Join(dir, dbName)
	statePath := filepath.Join(dir, stateName)

	st := newState(cfg.Protocol.DatabaseID, cfg.Protocol.StreamID, dbPath)
	if err := relay.ReadState(statePath, st); err != nil {
		return nil, err
	}
	if st.DatabaseID != "" && st.DatabaseID != cfg.Protocol.DatabaseID {
		return nil, fmt.Errorf("backup: the directory holds the backup of the database %q", st.DatabaseID)
	}

	app := &applier{
		dir:           dir,
		dbPath:        dbPath,
		statePath:     statePath,
		st:            st,
		applied:       st.AppliedSeq,
		pending:       st.AppliedSeq,
		needsSnapshot: st.NeedsSnapshot,
		full:          cfg.Protocol.Mode == protocol.ModeFull,
		abortCh:       make(chan struct{}),
		stagingNotify: make(chan struct{}),
	}
	app.installer = relay.NewInstaller(dir, dbPath, statePath, st, relay.Options{
		Prepare:        app.prepareSnapshot,
		Cleanup:        app.closeFile,
		Verify:         cfg.Verify,
		CheckIntegrity: cfg.CheckIntegrity,
	})
	// An installation that was interrupted is finished: the backup holds
	// either the old database or the new one, never half a file.
	if err := app.installer.Recover(); err != nil {
		return nil, err
	}
	pending, err := app.recoverPending()
	if err != nil {
		return nil, err
	}
	switch {
	case st.Paused:
		// The database belongs to the business. The backup does not open it
		// and it does not touch it until it is resumed.
		app.paused = true
		app.resume = make(chan struct{})
	case st.Phase == PhaseReady:
		// The relay writes the file of the backup database while it is in
		// sync. The file may not be in use by another process.
		if err := app.check(); err != nil {
			return nil, err
		}
		if err := app.open(); err != nil {
			return nil, err
		}
	}
	p := &Peer{cfg: cfg, dir: dir, app: app, paused: st.Paused}
	app.onInstalled = p.snapshotInstalled
	app.onSnapshotFailed = p.snapshotFailed
	runner, err := relay.NewRunner(cfg.Protocol, app, p.requireSnapshot)
	if err != nil {
		return nil, err
	}
	p.runner = runner
	if pending != nil {
		// The verification and the replay belong to the peer: a caller may
		// release the context it opened the peer with and keep the peer.
		app.startRecoveredPending(context.WithoutCancel(ctx), pending)
	}
	return p, nil
}

// Run dials the source and applies the increments it pushes.
//
// The run ends when the context is done. A stream that is not continuous any
// more does not end the run: the peer asks for a new snapshot and it opens
// the connection again.
//
// A backup that was paused before it was started tells the source about the
// pause again, so that the source does not push the increments of the stream
// into a database that the business owns.
func (p *Peer) Run(ctx context.Context, addr string) error {
	if p.isPaused() {
		applied, err := p.app.AppliedSeq(ctx)
		if err != nil {
			return err
		}
		if err := p.runner.Pause(ctx, applied); err != nil {
			p.fail(backupPause, err)
			return err
		}
	}
	return p.runner.Run(ctx, addr)
}

// Pause stops the backup and hands the backup database to the business.
//
// The source stops pushing the increments of the stream, the applier stops at
// the boundary of a segment, the applied sequence number is persisted and
// the file of the backup database is closed. The backup database is not
// touched any more when the call returns.
//
// A pause that the source does not answer still stops the backup: the backup
// does not write its database and the resume puts the source and the backup
// back in sync. The error tells that the source did not confirm the pause.
func (p *Peer) Pause(ctx context.Context) error {
	applied, err := p.app.AppliedSeq(ctx)
	if err != nil {
		return err
	}
	perr := p.runner.Pause(ctx, applied)
	aerr := p.app.Pause(ctx)
	p.mu.Lock()
	p.paused = true
	p.mu.Unlock()
	if perr != nil {
		p.fail(backupPause, perr)
		return perr
	}
	if aerr != nil {
		p.fail(backupPause, aerr)
		return aerr
	}
	// The pause worked: the failure of an earlier pause is over.
	p.heal(backupPause)
	return nil
}

// Resume takes the backup database back and continues the stream.
//
// The file of the backup database is opened again and the source continues
// after the sequence number the backup applied and persisted. The business
// has to close its connections to the backup database before the resume.
//
// A backup whose stream was reset while it was paused has no baseline any
// more. The pause ends and the backup asks for a new baseline, the resume
// reports it with ErrSnapshotRequired.
//
// A resume that is already running returns without an error.
func (p *Peer) Resume(ctx context.Context) error {
	p.mu.Lock()
	if !p.paused {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()

	p.app.expectEpoch(p.runner.Epoch())
	err := p.app.Resume(ctx)
	applied, aerr := p.app.AppliedSeq(ctx)
	if aerr != nil {
		return aerr
	}
	if err != nil && !errors.Is(err, ErrSnapshotRequired) {
		p.fail(backupPause, err)
		return err
	}
	// The source pushes the increments again. A backup that needs a new
	// baseline gets it with them.
	if perr := p.runner.Resume(ctx, applied); perr != nil {
		p.fail(backupPause, perr)
		return perr
	}
	// The source pushes the increments again: the failure of an earlier pause
	// is over.
	p.heal(backupPause)
	p.mu.Lock()
	p.paused = false
	p.mu.Unlock()
	if err != nil {
		// The baseline of the backup is not valid any more: the session
		// ends and the protocol retries with a new baseline. The session
		// is ended after the resume reached the source: its pause is
		// lifted before the connection closes.
		p.app.abortSession()
		p.fail(backupSnapshot, err)
		return err
	}
	return nil
}

// isPaused reports whether the backup does not touch its database.
func (p *Peer) isPaused() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paused
}

// Stats returns a snapshot of the state of the backup.
func (p *Peer) Stats() Stats {
	p.mu.Lock()
	state := StateSyncing
	if p.paused {
		state = StatePaused
	}
	live := p.app.statusSnapshot()
	st := Stats{
		State:            state,
		Mode:             p.cfg.Protocol.Mode.String(),
		AppliedSeq:       live.applied,
		StagedSeq:        live.staged,
		StagingBytes:     live.stagingBytes,
		InstallStage:     live.stage,
		Verifying:        live.verifying,
		VerifyError:      live.verifyError,
		Epoch:            live.epoch,
		LastAck:          p.runner.LastAck(),
		Connected:        p.runner.Connected(),
		Attempts:         p.runner.Attempts(),
		CorruptSegments:  p.runner.CorruptSegments(),
		SnapshotRequired: p.snapshotRequired,
		SnapshotReason:   p.snapshotReason,
	}
	p.mu.Unlock()

	// The failure of the backup itself comes first: the connection failure
	// of the runner is reported when the backup has none.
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

	st.LastSnapshot = live.snapshotAt
	st.LastSnapshotBytes = live.snapshotSize
	st.Snapshots = live.snapshots
	st.ApplyErrors = live.applyErrors
	st.Snapshot = p.runner.SnapshotProgress()
	if st.InstallStage == "" && st.Snapshot.Active {
		st.InstallStage = StageDownloading
	}
	if !st.LastAck.IsZero() {
		st.Lag = time.Since(st.LastAck)
	}
	return st
}

// requireSnapshot tells the applier that its baseline is not valid any more.
//
// The stream of the source is not continuous any more, only a new snapshot
// brings the backup back.
func (p *Peer) requireSnapshot(err error) {
	reason := err
	if aerr := p.app.takeAbortError(); aerr != nil {
		reason = aerr
	}
	p.mu.Lock()
	p.snapshotRequired++
	p.snapshotReason = reason.Error()
	p.mu.Unlock()
	p.fail(backupSnapshot, reason)
	p.app.requireSnapshot()
}

// snapshotFailed records a failure of the verification or of the assembly of
// a pending baseline.
func (p *Peer) snapshotFailed(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	p.snapshotReason = err.Error()
	p.mu.Unlock()
	p.fail(backupSnapshot, err)
}

// snapshotInstalled ends the failure of the baseline: the backup holds a new
// one.
func (p *Peer) snapshotInstalled() {
	p.heal(backupSnapshot)
}

// fail remembers a failure of the backup.
//
// The kind names the operation the failure belongs to: the failure is over
// when an operation of that kind worked.
func (p *Peer) fail(kind backupKind, err error) {
	p.failures.Fail(kind, err)
}

// heal ends the failure of the kind: an operation of that kind worked.
func (p *Peer) heal(kind backupKind) {
	p.failures.Heal(kind)
}
