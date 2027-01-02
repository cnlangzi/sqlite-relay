package backup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// stopTestApplier stops the background work of an applier and closes its
// files without touching the state, the way the end of a process does.
func stopTestApplier(t *testing.T, app *applier) {
	t.Helper()
	app.mu.Lock()
	cancel := app.pendingCancel
	done := app.pendingDone
	app.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the background work of the applier did not stop")
		}
	}
	app.mu.Lock()
	_ = app.closeFile()
	if app.staging != nil {
		app.staging.close()
		app.staging = nil
	}
	app.mu.Unlock()
}

// prepareNormalizedSnapshot normalizes the header of the snapshot file as the
// backup applier does.
func prepareNormalizedSnapshot(f *os.File, meta protocol.SnapshotMeta) error {
	return normalizeHeader(f, uint32(meta.Bytes/uint64(meta.PageSize)))
}

// TestOpenAdoptsASealedSnapshotWithoutAPendingState covers the crash after
// the download was sealed and before the pending baseline was written: Open
// adopts the complete temporary snapshot and installs it without asking the
// source for the snapshot again.
func TestOpenAdoptsASealedSnapshotWithoutAPendingState(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	backupDir := filepath.Join(root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("create the backup directory: %v", err)
	}
	dbPath := filepath.Join(backupDir, dbName)
	statePath := filepath.Join(backupDir, stateName)
	st := newState(cfg.Protocol.DatabaseID, cfg.Protocol.StreamID, dbPath)
	if err := writeState(statePath, st); err != nil {
		t.Fatalf("writeState: %v", err)
	}
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)
	meta := snapshotMeta(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	inst := relay.NewInstaller(backupDir, dbPath, statePath, st, relay.Options{})
	w, err := inst.BeginSnapshot(context.Background(), meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	if _, err := w.WriteAt(mustRead(t, primary), 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	if err := inst.Seal(context.Background()); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	var checks atomic.Int64
	cfg.Verify = true
	cfg.CheckIntegrity = func(ctx context.Context, path string) error {
		checks.Add(1)
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !waitFor(t, func() bool {
		st, err := readState(statePath)
		return err == nil && st != nil && st.Pending == nil && st.Phase == PhaseReady && st.AppliedSeq == 10 && stagingGone(dbPath)
	}) {
		st, _ := readState(statePath)
		t.Fatalf("the sealed snapshot was not installed: %+v", st)
	}
	if got := checks.Load(); got != 1 {
		t.Errorf("the integrity check ran %d times, want 1", got)
	}
	if got := peer.Stats().Snapshots; got != 1 {
		t.Errorf("the backup installed %d snapshots, want 1", got)
	}
	if rows := query(t, dbPath); len(rows) != 1 || rows[0] != "first" {
		t.Errorf("the backup holds %v, want the snapshot row", rows)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume", dbPath + ".staging"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s is still there after the installation: %v", path, err)
		}
	}
}

// TestOpenRecoversVerificationAndDurableStagingAfterACrash covers the crash
// while the snapshot is verified and the increments are staged: the local
// complete snapshot is verified, the staged increments are replayed and the
// durable frontier is restored without the source.
func TestOpenRecoversVerificationAndDurableStagingAfterACrash(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	backupDir := filepath.Join(root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("create the backup directory: %v", err)
	}
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, backupDir, cfg.Protocol.DatabaseID, relay.Options{Verify: true, CheckIntegrity: gate.hook})
	ctx := context.Background()
	startTestSnapshot(t, app, primary, cfg.Protocol.DatabaseID, 3, 10, true)
	gate.wait(t)
	write(t, primary, "second")
	if err := app.Apply(ctx, transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !waitFor(t, func() bool {
		st, err := readState(app.statePath)
		return err == nil && st != nil && st.Pending != nil &&
			st.Pending.Stage == StageVerifying && st.Pending.StagedSeq == 11
	}) {
		st, _ := readState(app.statePath)
		t.Fatalf("the pending state is not persisted: %+v", st)
	}
	// The process dies: the worker stops without recording a failure and
	// the files stay on the disk.
	stopTestApplier(t, app)

	verifyStarted := make(chan struct{})
	verifyRelease := make(chan struct{})
	var startedOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(verifyRelease) }) }
	t.Cleanup(release)
	var checks atomic.Int64
	cfg.Verify = true
	cfg.CheckIntegrity = func(ctx context.Context, path string) error {
		checks.Add(1)
		startedOnce.Do(func() { close(verifyStarted) })
		select {
		case <-verifyRelease:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer, err := Open(runCtx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	select {
	case <-verifyStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the verification did not start after the restart")
	}
	// The context that opened the peer is released: the peer keeps the
	// verification and the replay.
	cancel()
	release()
	dbPath := filepath.Join(backupDir, dbName)
	statePath := filepath.Join(backupDir, stateName)
	if !waitFor(t, func() bool {
		st, err := readState(statePath)
		return err == nil && st != nil && st.Pending == nil && st.AppliedSeq == 11 && stagingGone(dbPath)
	}) {
		st, _ := readState(statePath)
		t.Fatalf("the pending baseline was not recovered: %+v", st)
	}
	if got := checks.Load(); got != 1 {
		t.Errorf("the integrity check ran %d times after the restart, want 1", got)
	}
	if rows := query(t, dbPath); len(rows) != 2 || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the snapshot and the staged increment", rows)
	}
	if got := peer.Stats().AppliedSeq; got != 11 {
		t.Errorf("the backup reports the applied sequence %d, want 11", got)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume", dbPath + ".staging"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s is still there after the recovery: %v", path, err)
		}
	}
}

// TestOpenSkipsVerificationWhenThePreparedChecksumWasRecorded covers the
// crash after the snapshot was verified and before the rename: the recovery
// trusts the recorded checksum and promotes the prepared snapshot without
// running the integrity check again.
func TestOpenSkipsVerificationWhenThePreparedChecksumWasRecorded(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	backupDir := filepath.Join(root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("create the backup directory: %v", err)
	}
	dbPath := filepath.Join(backupDir, dbName)
	statePath := filepath.Join(backupDir, stateName)
	oldPrimary := newTestDatabase(t, t.TempDir(), "old.db", true)
	oldBytes := mustRead(t, oldPrimary)
	if err := os.WriteFile(dbPath, oldBytes, 0o644); err != nil {
		t.Fatalf("write the old backup: %v", err)
	}
	oldSum := checksum(t, dbPath)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)
	meta := snapshotMeta(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	st := &state{Common: relay.Common{
		Version:        stateVersion,
		Phase:          PhaseReady,
		DatabaseID:     cfg.Protocol.DatabaseID,
		StreamID:       cfg.Protocol.StreamID,
		Epoch:          1,
		AppliedSeq:     5,
		PageSize:       testPageSize,
		DBPath:         dbPath,
		SnapshotBytes:  uint64(len(oldBytes)),
		SnapshotSHA256: oldSum,
	}}
	if err := writeState(statePath, st); err != nil {
		t.Fatalf("writeState: %v", err)
	}
	inst := relay.NewInstaller(backupDir, dbPath, statePath, st, relay.Options{Prepare: prepareNormalizedSnapshot})
	w, err := inst.BeginSnapshot(context.Background(), meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	if _, err := w.WriteAt(mustRead(t, primary), 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	if err := inst.Seal(context.Background()); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := inst.PrepareSealed(context.Background()); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	sum, err := inst.ChecksumSealed(context.Background())
	if err != nil {
		t.Fatalf("ChecksumSealed: %v", err)
	}
	write(t, primary, "second")
	tx11 := transaction(t, primary, 11)
	id := stagingIdentity{
		databaseID:  segment.DatabaseID(cfg.Protocol.DatabaseID),
		epoch:       meta.Epoch,
		baselineSeq: meta.BaselineSeq,
		pageSize:    meta.PageSize,
	}
	stg, err := createStaging(dbPath+".staging", id)
	if err != nil {
		t.Fatalf("createStaging: %v", err)
	}
	if err := stg.apply(tx11); err != nil {
		t.Fatalf("stage the increment: %v", err)
	}
	if err := stg.flush(); err != nil {
		t.Fatalf("flush the staging log: %v", err)
	}
	stagingBytes := uint64(stg.committed)
	stg.close()
	st.Pending = &pendingState{
		Stage:            StageVerifying,
		StreamID:         meta.StreamID,
		Epoch:            meta.Epoch,
		BaselineSeq:      meta.BaselineSeq,
		PageSize:         meta.PageSize,
		SnapshotBytes:    meta.Bytes,
		Checksum:         hex.EncodeToString(meta.Checksum[:]),
		ChecksumVerified: true,
		PreparedChecksum: sum,
		StagedSeq:        11,
		StagingBytes:     stagingBytes,
	}
	if err := writeState(statePath, st); err != nil {
		t.Fatalf("writeState: %v", err)
	}

	var checks atomic.Int64
	cfg.Verify = true
	cfg.CheckIntegrity = func(ctx context.Context, path string) error {
		checks.Add(1)
		return errors.New("the integrity check may not run again")
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := Open(runCtx, cfg); err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !waitFor(t, func() bool {
		st, err := readState(statePath)
		return err == nil && st != nil && st.Pending == nil && st.AppliedSeq == 11 && st.Phase == PhaseReady && stagingGone(dbPath)
	}) {
		st, _ := readState(statePath)
		t.Fatalf("the verified snapshot was not promoted: %+v", st)
	}
	if got := checks.Load(); got != 0 {
		t.Errorf("the integrity check ran %d times after the restart, want none", got)
	}
	if rows := query(t, dbPath); len(rows) != 2 || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the promoted snapshot and the incremental row", rows)
	}
}

// TestOpenFinishesTheReplayAfterAPromotionCrash covers the crash after the
// rename while the staged increments are replayed: the recovery skips the
// transactions that are already applied and continues with the next one.
func TestOpenFinishesTheReplayAfterAPromotionCrash(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	backupDir := filepath.Join(root, cfg.Protocol.DatabaseID)
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatalf("create the backup directory: %v", err)
	}
	dbPath := filepath.Join(backupDir, dbName)
	statePath := filepath.Join(backupDir, stateName)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)
	meta := snapshotMeta(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	snapshotBytes := mustRead(t, primary)
	if err := os.WriteFile(dbPath, snapshotBytes, 0o644); err != nil {
		t.Fatalf("write the promoted snapshot: %v", err)
	}
	f, err := os.OpenFile(dbPath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open the promoted snapshot: %v", err)
	}
	if err := normalizeHeader(f, uint32(len(snapshotBytes)/testPageSize)); err != nil {
		t.Fatalf("normalizeHeader: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync the promoted snapshot: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close the promoted snapshot: %v", err)
	}
	sum := checksum(t, dbPath)

	write(t, primary, "second")
	tx11 := transaction(t, primary, 11)
	// The first transaction was replayed before the crash. Its pages are in
	// the database and its sequence number is in the state.
	f, err = os.OpenFile(dbPath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open the database for tx 11: %v", err)
	}
	for _, pg := range tx11.Pages {
		if _, err := f.WriteAt(pg.Data, int64(pg.Pgno-1)*int64(testPageSize)); err != nil {
			t.Fatalf("write tx 11 page: %v", err)
		}
	}
	if err := f.Truncate(int64(tx11.CommitPages) * int64(testPageSize)); err != nil {
		t.Fatalf("truncate tx 11: %v", err)
	}
	if err := normalizeHeader(f, tx11.CommitPages); err != nil {
		t.Fatalf("normalizeHeader tx 11: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("sync tx 11: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close tx 11: %v", err)
	}
	write(t, primary, "third")
	tx12 := transaction(t, primary, 12)

	id := stagingIdentity{
		databaseID:  segment.DatabaseID(cfg.Protocol.DatabaseID),
		epoch:       meta.Epoch,
		baselineSeq: meta.BaselineSeq,
		pageSize:    meta.PageSize,
	}
	stg, err := createStaging(dbPath+".staging", id)
	if err != nil {
		t.Fatalf("createStaging: %v", err)
	}
	if err := stg.apply(tx11); err != nil {
		t.Fatalf("stage tx 11: %v", err)
	}
	if err := stg.apply(tx12); err != nil {
		t.Fatalf("stage tx 12: %v", err)
	}
	if err := stg.flush(); err != nil {
		t.Fatalf("flush the staging log: %v", err)
	}
	stagingBytes := uint64(stg.committed)
	stg.close()

	st := &state{
		Common: relay.Common{
			Version:        stateVersion,
			Phase:          PhaseReady,
			DatabaseID:     cfg.Protocol.DatabaseID,
			StreamID:       meta.StreamID,
			Epoch:          meta.Epoch,
			AppliedSeq:     11,
			PageSize:       meta.PageSize,
			DBPath:         dbPath,
			SnapshotBytes:  meta.Bytes,
			SnapshotSHA256: sum,
		},
		Pending: &pendingState{
			Stage:            StageAssembling,
			StreamID:         meta.StreamID,
			Epoch:            meta.Epoch,
			BaselineSeq:      meta.BaselineSeq,
			PageSize:         meta.PageSize,
			SnapshotBytes:    meta.Bytes,
			Checksum:         hex.EncodeToString(meta.Checksum[:]),
			ChecksumVerified: true,
			PreparedChecksum: sum,
			StagedSeq:        12,
			StagingBytes:     stagingBytes,
		},
	}
	if err := writeState(statePath, st); err != nil {
		t.Fatalf("writeState: %v", err)
	}

	var checks atomic.Int64
	cfg.Verify = true
	cfg.CheckIntegrity = func(ctx context.Context, path string) error {
		checks.Add(1)
		return errors.New("the integrity check may not run during the replay")
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer, err := Open(runCtx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !waitFor(t, func() bool {
		st, err := readState(statePath)
		return err == nil && st != nil && st.Pending == nil && st.AppliedSeq == 12 && stagingGone(dbPath)
	}) {
		st, _ := readState(statePath)
		t.Fatalf("the replay did not finish: %+v", st)
	}
	if got := checks.Load(); got != 0 {
		t.Errorf("the integrity check ran %d times during the replay recovery, want none", got)
	}
	if rows := query(t, dbPath); len(rows) != 3 || rows[2] != "third" {
		t.Errorf("the backup holds %v, want the three rows", rows)
	}
	if got := peer.Stats().ApplyErrors; got != 0 {
		t.Errorf("the recovery counted %d apply errors, want none", got)
	}
	if got := peer.Stats().Snapshots; got != 0 {
		t.Errorf("the recovery counted %d snapshots, want none: the snapshot was installed before the restart", got)
	}
	if got := peer.Stats().AppliedSeq; got != 12 {
		t.Errorf("the backup reports the applied sequence %d, want 12", got)
	}
}

// TestOpenDiscardsAPendingBaselineWhoseIdentityDoesNotMatch checks that a
// pending baseline that cannot be proven to belong to its snapshot and its
// staging log is thrown away and a new baseline is requested.
func TestOpenDiscardsAPendingBaselineWhoseIdentityDoesNotMatch(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T, stagingPath string)
	}{
		{
			name: "a staging log of another epoch",
			build: func(t *testing.T, stagingPath string) {
				s, err := createStaging(stagingPath, stagingIdentity{
					databaseID:  segment.DatabaseID("app.db"),
					epoch:       4,
					baselineSeq: 10,
					pageSize:    testPageSize,
				})
				if err != nil {
					t.Fatalf("createStaging: %v", err)
				}
				if err := s.apply(testTinyTx(11)); err != nil {
					t.Fatalf("apply: %v", err)
				}
				if err := s.flush(); err != nil {
					t.Fatalf("flush: %v", err)
				}
				s.close()
			},
		},
		{
			name: "a checksum of another snapshot",
			build: func(t *testing.T, stagingPath string) {
				s, err := createStaging(stagingPath, stagingIdentity{
					databaseID:  segment.DatabaseID("app.db"),
					epoch:       3,
					baselineSeq: 10,
					pageSize:    testPageSize,
				})
				if err != nil {
					t.Fatalf("createStaging: %v", err)
				}
				s.close()
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := t.TempDir()
			cfg := testConfig(t, root)
			backupDir := filepath.Join(root, cfg.Protocol.DatabaseID)
			if err := os.MkdirAll(backupDir, 0o755); err != nil {
				t.Fatalf("create the backup directory: %v", err)
			}
			dbPath := filepath.Join(backupDir, dbName)
			statePath := filepath.Join(backupDir, stateName)
			oldPrimary := newTestDatabase(t, t.TempDir(), "old.db", true)
			oldBytes := mustRead(t, oldPrimary)
			if err := os.WriteFile(dbPath, oldBytes, 0o644); err != nil {
				t.Fatalf("write the old backup: %v", err)
			}
			oldSum := checksum(t, dbPath)
			primary := newTestDatabase(t, t.TempDir(), "primary.db", true)
			meta := snapshotMeta(t, primary, cfg.Protocol.DatabaseID, 3, 10)
			st := &state{Common: relay.Common{
				Version:        stateVersion,
				Phase:          PhaseReady,
				DatabaseID:     cfg.Protocol.DatabaseID,
				StreamID:       cfg.Protocol.StreamID,
				Epoch:          1,
				AppliedSeq:     5,
				PageSize:       testPageSize,
				DBPath:         dbPath,
				SnapshotBytes:  uint64(len(oldBytes)),
				SnapshotSHA256: oldSum,
			}}
			if err := writeState(statePath, st); err != nil {
				t.Fatalf("writeState: %v", err)
			}
			inst := relay.NewInstaller(backupDir, dbPath, statePath, st, relay.Options{})
			w, err := inst.BeginSnapshot(context.Background(), meta, 1)
			if err != nil {
				t.Fatalf("BeginSnapshot: %v", err)
			}
			if _, err := w.WriteAt(mustRead(t, primary), 0); err != nil {
				t.Fatalf("write the snapshot: %v", err)
			}
			if err := inst.Seal(context.Background()); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			checksumHex := hex.EncodeToString(meta.Checksum[:])
			if c.name == "a checksum of another snapshot" {
				sum := sha256.Sum256([]byte("another snapshot"))
				checksumHex = hex.EncodeToString(sum[:])
			}
			st.Pending = &pendingState{
				Stage:         StageSealed,
				StreamID:      meta.StreamID,
				Epoch:         meta.Epoch,
				BaselineSeq:   meta.BaselineSeq,
				PageSize:      meta.PageSize,
				SnapshotBytes: meta.Bytes,
				Checksum:      checksumHex,
				StagedSeq:     meta.BaselineSeq,
			}
			if err := writeState(statePath, st); err != nil {
				t.Fatalf("writeState: %v", err)
			}
			c.build(t, dbPath+".staging")

			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			peer, err := Open(runCtx, cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			state, err := readState(statePath)
			if err != nil {
				t.Fatalf("readState: %v", err)
			}
			if state.Pending != nil || !state.NeedsSnapshot {
				t.Errorf("the state is pending=%+v needsSnapshot=%v, want no pending and needs snapshot",
					state.Pending, state.NeedsSnapshot)
			}
			if got := checksum(t, dbPath); got != oldSum {
				t.Error("the old backup database changed after the pending baseline was discarded")
			}
			if !peer.app.NeedsSnapshot() {
				t.Error("the backup does not ask for a new baseline")
			}
			for _, path := range []string{dbPath + ".new", dbPath + ".new.resume", dbPath + ".staging"} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("%s was not removed with the invalid pending baseline: %v", path, err)
				}
			}
		})
	}
}
