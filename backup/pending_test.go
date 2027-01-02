package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// testGate holds a verification hook until the test opens it.
type testGate struct {
	started chan struct{}
	release chan struct{}
	err     error
	once    sync.Once
	open    sync.Once
}

// newTestGate returns a gate whose hook is released when open is called and
// fails with err.
func newTestGate(t *testing.T, err error) *testGate {
	t.Helper()
	g := &testGate{started: make(chan struct{}), release: make(chan struct{}), err: err}
	t.Cleanup(g.openGate)
	return g
}

// hook waits until the test opens the gate.
func (g *testGate) hook(ctx context.Context, path string) error {
	g.once.Do(func() { close(g.started) })
	select {
	case <-g.release:
		return g.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// openGate releases the hook.
func (g *testGate) openGate() { g.open.Do(func() { close(g.release) }) }

// wait waits until the verification hook started.
func (g *testGate) wait(t *testing.T) {
	t.Helper()
	select {
	case <-g.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the verification did not start")
	}
}

// startTestSnapshot begins a snapshot of the primary database and seals it.
func startTestSnapshot(t *testing.T, app *applier, primary, databaseID string, epoch, baseline uint64, seal bool) protocol.SnapshotMeta {
	t.Helper()
	meta := snapshotMeta(t, primary, databaseID, epoch, baseline)
	w, err := app.BeginSnapshot(context.Background(), meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	b := mustRead(t, primary)
	if _, err := w.WriteAt(b, 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	if seal {
		if err := app.SealSnapshot(context.Background()); err != nil {
			t.Fatalf("SealSnapshot: %v", err)
		}
	}
	return meta
}

// waitPendingGone waits until the state holds no pending baseline and the
// staging log of the baseline was removed.
func waitPendingGone(t *testing.T, app *applier) *state {
	t.Helper()
	var st *state
	if !waitFor(t, func() bool {
		var err error
		st, err = readState(app.statePath)
		return err == nil && st != nil && st.Pending == nil && stagingGone(app.dbPath)
	}) {
		t.Fatalf("the pending baseline is still in the state: %+v", st)
	}
	return st
}

// TestPendingBaselineStagesAndReplaysWhileVerificationBlocks checks that the
// sealed baseline accepts and stages increments while the integrity check is
// blocked and replays them once the check passes.
func TestPendingBaselineStagesAndReplaysWhileVerificationBlocks(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: gate.hook})
	ctx := context.Background()

	meta := startTestSnapshot(t, app, primary, "app.db", 3, 10, true)
	gate.wait(t)
	if !waitFor(t, func() bool { return app.statusSnapshot().stage == StageVerifying }) {
		t.Fatalf("the stage is %q, want %q", app.statusSnapshot().stage, StageVerifying)
	}
	if app.NeedsSnapshot() {
		t.Fatal("the backup asks for a snapshot while its baseline is pending")
	}
	if got := app.Epoch(); got != 3 {
		t.Errorf("the epoch is %d, want 3", got)
	}
	if applied, _ := app.AppliedSeq(ctx); applied != meta.BaselineSeq {
		t.Errorf("the durable frontier is %d, want the baseline %d", applied, meta.BaselineSeq)
	}
	if _, err := os.Stat(filepath.Join(dir, dbName)); !os.IsNotExist(err) {
		t.Errorf("the backup database exists while the snapshot is verified: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, dbName+".staging")); err != nil {
		t.Errorf("the staging log is missing while the snapshot is verified: %v", err)
	}

	// The increments that follow the baseline are staged and durable while
	// the verification is still blocked.
	for i, v := range []string{"second", "third", "fourth"} {
		write(t, primary, v)
		tx := transaction(t, primary, uint64(11+i))
		if err := app.Apply(ctx, tx); err != nil {
			t.Fatalf("Apply(%d): %v", tx.Seq, err)
		}
		if err := app.Flush(ctx); err != nil {
			t.Fatalf("Flush(%d): %v", tx.Seq, err)
		}
		want := uint64(11 + i)
		if applied, _ := app.AppliedSeq(ctx); applied != want {
			t.Errorf("the durable frontier is %d, want %d", applied, want)
		}
		st, err := readState(app.statePath)
		if err != nil {
			t.Fatalf("readState: %v", err)
		}
		if st.Pending == nil || st.Pending.StagedSeq != want || st.Pending.Stage != StageVerifying {
			t.Errorf("the pending state is %+v, want stage %q at %d", st.Pending, StageVerifying, want)
		}
		live := app.statusSnapshot()
		if live.staged != want || live.durable != want || live.applied != 0 || live.stagingBytes == 0 {
			t.Errorf("the status is %+v, want staged %d, durable %d and applied 0", live, want, want)
		}
	}
	// Applying the same transaction again in the staging mode is idempotent.
	if err := app.Apply(ctx, transaction(t, primary, 13)); err != nil {
		t.Fatalf("Apply of the last transaction again: %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush of the last transaction again: %v", err)
	}

	// The verification passes: the snapshot is promoted and the staged
	// increments are replayed into the database.
	gate.openGate()
	st := waitPendingGone(t, app)
	if st.Phase != PhaseReady || st.AppliedSeq != 13 {
		t.Errorf("the state is %s at %d, want %s at 13", st.Phase, st.AppliedSeq, PhaseReady)
	}
	if !waitFor(t, func() bool {
		applied, _ := app.AppliedSeq(ctx)
		return applied == 13
	}) {
		applied, _ := app.AppliedSeq(ctx)
		t.Fatalf("the backup applied %d, want 13", applied)
	}
	backupPath := filepath.Join(dir, dbName)
	if rows := query(t, backupPath); len(rows) != 4 || rows[0] != "first" || rows[3] != "fourth" {
		t.Errorf("the backup holds %v, want the four rows of the primary", rows)
	}
	// The state is written before the staging log is removed, so wait until
	// the cleanup finished.
	for _, path := range []string{backupPath + ".staging", backupPath + ".new", backupPath + ".new.resume"} {
		if !waitFor(t, func() bool {
			_, err := os.Stat(path)
			return os.IsNotExist(err)
		}) {
			_, err := os.Stat(path)
			t.Errorf("%s was not removed after the replay: %v", path, err)
		}
	}
	if got := app.statusSnapshot(); got.snapshots != 1 || got.verifyError != "" {
		t.Errorf("the status is %+v, want one snapshot and no verification error", got)
	}
}

// TestPendingBaselineReplaysRecordsWithMultipleTransactions checks that a
// staging record that holds more than one transaction is replayed in order:
// the open record is flushed at the barrier of the segment and every
// transaction of the record advances the database.
func TestPendingBaselineReplaysRecordsWithMultipleTransactions(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: gate.hook})
	ctx := context.Background()

	startTestSnapshot(t, app, primary, "app.db", 3, 10, true)
	gate.wait(t)

	// The three transactions of the segment are staged in one record.
	for i, v := range []string{"second", "third", "fourth"} {
		write(t, primary, v)
		if err := app.Apply(ctx, transaction(t, primary, uint64(11+i))); err != nil {
			t.Fatalf("Apply(%d): %v", 11+i, err)
		}
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if applied, _ := app.AppliedSeq(ctx); applied != 13 {
		t.Errorf("the durable frontier is %d, want 13", applied)
	}

	gate.openGate()
	st := waitPendingGone(t, app)
	if st.Phase != PhaseReady || st.AppliedSeq != 13 || st.NeedsSnapshot {
		t.Errorf("the state is %s at %d (needs snapshot %v), want %s at 13", st.Phase, st.AppliedSeq, st.NeedsSnapshot, PhaseReady)
	}
	rows := query(t, filepath.Join(dir, dbName))
	if len(rows) != 4 || rows[0] != "first" || rows[1] != "second" || rows[2] != "third" || rows[3] != "fourth" {
		t.Errorf("the backup holds %v, want the four rows of the primary", rows)
	}
}

// TestVerificationFailureDiscardsThePendingBaselineAndKeepsTheOldDatabase
// checks that a failed integrity check removes the temporary snapshot, the
// resume record and the staging log and leaves the old backup untouched.
func TestVerificationFailureDiscardsThePendingBaselineAndKeepsTheOldDatabase(t *testing.T) {
	dir := t.TempDir()
	oldPrimary := newTestDatabase(t, dir, "old.db", true)
	newPrimary := newTestDatabase(t, dir, "new.db", true)
	write(t, newPrimary, "replacement")
	gate := newTestGate(t, errors.New("integrity_check reported damage"))
	var armed atomic.Bool
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: func(ctx context.Context, path string) error {
		if !armed.Load() {
			return nil
		}
		return gate.hook(ctx, path)
	}})
	ctx := context.Background()

	// The backup holds an old baseline. The synchronous installation of the
	// old baseline does not gate the check of the new baseline.
	installSnapshot(t, app, oldPrimary, "app.db", 1, 5)
	armed.Store(true)
	backupPath := filepath.Join(dir, dbName)
	oldSum := checksum(t, backupPath)
	failed := make(chan error, 1)
	app.onSnapshotFailed = func(err error) { failed <- err }

	// The new baseline is sealed and the verification blocks.
	startTestSnapshot(t, app, newPrimary, "app.db", 2, 10, true)
	gate.wait(t)
	write(t, newPrimary, "newer")
	if err := app.Apply(ctx, transaction(t, newPrimary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if applied, _ := app.AppliedSeq(ctx); applied != 11 {
		t.Fatalf("the durable frontier is %d, want 11", applied)
	}

	gate.openGate()
	st := waitPendingGone(t, app)
	if !st.NeedsSnapshot {
		t.Error("the state does not tell that the backup needs a new baseline")
	}
	if st.AppliedSeq != 5 {
		t.Errorf("the state applied %d, want the old baseline 5", st.AppliedSeq)
	}
	if !app.NeedsSnapshot() {
		t.Error("the backup does not ask for a new baseline after the failed verification")
	}
	select {
	case err := <-failed:
		if err == nil || !strings.Contains(err.Error(), "damage") {
			t.Errorf("the snapshot failure is %v, want the integrity error", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("the peer was not told about the failed verification")
	}
	live := app.statusSnapshot()
	if live.verifyError == "" || !strings.Contains(live.verifyError, "damage") {
		t.Errorf("the status holds the verification error %q, want the failure", live.verifyError)
	}
	select {
	case <-app.Abort():
	default:
		t.Error("the abort channel is still open after the failed verification")
	}
	if got := checksum(t, backupPath); got != oldSum {
		t.Error("the old backup database changed after the failed verification")
	}
	if rows := query(t, backupPath); len(rows) != 1 || rows[0] != "first" {
		t.Errorf("the old backup holds %v, want the old rows", rows)
	}
	for _, path := range []string{backupPath + ".staging", backupPath + ".new", backupPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed by the failed verification: %v", path, err)
		}
	}
}

// TestChecksumFailureDiscardsThePendingBaseline checks that a snapshot whose
// checksum does not match the manifest never reaches the database.
func TestChecksumFailureDiscardsThePendingBaseline(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	ctx := context.Background()

	meta := snapshotMeta(t, primary, "app.db", 3, 10)
	meta.Checksum[0] ^= 0xff
	w, err := app.BeginSnapshot(ctx, meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	if _, err := w.WriteAt(mustRead(t, primary), 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	if err := app.SealSnapshot(ctx); err != nil {
		t.Fatalf("SealSnapshot: %v", err)
	}
	st := waitPendingGone(t, app)
	if !st.NeedsSnapshot || st.Phase != PhaseEmpty {
		t.Errorf("the state is %s and needs snapshot %v, want %s and true", st.Phase, st.NeedsSnapshot, PhaseEmpty)
	}
	if live := app.statusSnapshot(); !strings.Contains(live.verifyError, "checksum") {
		t.Errorf("the verification error is %q, want the checksum failure", live.verifyError)
	}
	backupPath := filepath.Join(dir, dbName)
	if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
		t.Errorf("the backup database was created after a checksum failure: %v", err)
	}
	for _, path := range []string{backupPath + ".staging", backupPath + ".new", backupPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed by the checksum failure: %v", path, err)
		}
	}
	select {
	case <-app.Abort():
	default:
		t.Error("the abort channel is still open after the checksum failure")
	}
}

// TestVerifyDisabledUsesTheSameStateMachine checks that Verify=false skips
// only the integrity check: the snapshot is sealed, promoted and replayed into
// the database.
func TestVerifyDisabledUsesTheSameStateMachine(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	var calls atomic.Int64
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: false, CheckIntegrity: func(ctx context.Context, path string) error {
		calls.Add(1)
		return errors.New("the integrity check may not run")
	}})
	ctx := context.Background()
	startTestSnapshot(t, app, primary, "app.db", 3, 10, true)
	st := waitPendingGone(t, app)
	if st.Phase != PhaseReady || st.AppliedSeq != 10 {
		t.Errorf("the state is %s at %d, want %s at 10", st.Phase, st.AppliedSeq, PhaseReady)
	}
	if got := calls.Load(); got != 0 {
		t.Errorf("the integrity check ran %d times while Verify is false, want none", got)
	}
	backupPath := filepath.Join(dir, dbName)
	if rows := query(t, backupPath); len(rows) != 1 || rows[0] != "first" {
		t.Errorf("the backup holds %v, want the snapshot row", rows)
	}
	// The backup continues in the direct mode after the replay.
	write(t, primary, "second")
	if err := app.Apply(ctx, transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if rows := query(t, backupPath); len(rows) != 2 || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the two rows", rows)
	}
}

// TestPauseDuringPendingBaselineDiscardsTheInstallation checks that a pause
// abandons the pending baseline, keeps the old database and makes the resume
// ask for a new baseline. The pause returns even while the integrity check
// itself does not watch the context.
func TestPauseDuringPendingBaselineDiscardsTheInstallation(t *testing.T) {
	dir := t.TempDir()
	oldPrimary := newTestDatabase(t, dir, "old.db", true)
	newPrimary := newTestDatabase(t, dir, "new.db", true)
	write(t, newPrimary, "replacement")
	started := make(chan struct{})
	release := make(chan struct{})
	var once, open sync.Once
	t.Cleanup(func() { open.Do(func() { close(release) }) })
	var armed atomic.Bool
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: func(ctx context.Context, path string) error {
		if !armed.Load() {
			return nil
		}
		// The hook ignores the context on purpose: the pause has to return.
		once.Do(func() { close(started) })
		<-release
		return nil
	}})
	ctx := context.Background()
	installSnapshot(t, app, oldPrimary, "app.db", 1, 5)
	armed.Store(true)
	backupPath := filepath.Join(dir, dbName)
	oldSum := checksum(t, backupPath)

	startTestSnapshot(t, app, newPrimary, "app.db", 2, 10, true)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the verification did not start")
	}
	write(t, newPrimary, "newer")
	if err := app.Apply(ctx, transaction(t, newPrimary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	pauseCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := app.Pause(pauseCtx); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	st, err := readState(app.statePath)
	if err != nil {
		t.Fatalf("readState: %v", err)
	}
	if !st.Paused || st.Pending != nil || !st.NeedsSnapshot {
		t.Errorf("the state is paused=%v pending=%+v needsSnapshot=%v, want paused, no pending, needs snapshot",
			st.Paused, st.Pending, st.NeedsSnapshot)
	}
	if got := checksum(t, backupPath); got != oldSum {
		t.Error("the old backup database changed while the pending baseline was paused")
	}
	for _, path := range []string{backupPath + ".staging", backupPath + ".new", backupPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s is still there after the pause: %v", path, err)
		}
	}
	select {
	case <-app.Abort():
		t.Error("the session was ended while the backup was only paused")
	default:
	}
	if err := app.Resume(ctx); !errors.Is(err, ErrSnapshotRequired) {
		t.Fatalf("Resume returned %v, want ErrSnapshotRequired", err)
	}
	st, err = readState(app.statePath)
	if err != nil {
		t.Fatalf("readState: %v", err)
	}
	if st.Paused {
		t.Error("the resume kept the pause in the state")
	}
	if !app.NeedsSnapshot() {
		t.Error("the resumed backup does not ask for a new baseline")
	}
	open.Do(func() { close(release) })
}

// TestPendingBaselineSurvivesTheCancellationOfItsStartingContext checks
// that the background verification and replay of a pending baseline belong
// to the peer: canceling the context that sealed the snapshot does not
// strand the baseline.
func TestPendingBaselineSurvivesTheCancellationOfItsStartingContext(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: gate.hook})
	bg := context.Background()
	startCtx, cancel := context.WithCancel(bg)

	meta := snapshotMeta(t, primary, "app.db", 3, 10)
	w, err := app.BeginSnapshot(startCtx, meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	if _, err := w.WriteAt(mustRead(t, primary), 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	if err := app.SealSnapshot(startCtx); err != nil {
		t.Fatalf("SealSnapshot: %v", err)
	}
	gate.wait(t)
	cancel()

	write(t, primary, "second")
	if err := app.Apply(bg, transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(bg); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	gate.openGate()
	st := waitPendingGone(t, app)
	if st.Phase != PhaseReady || st.AppliedSeq != 11 {
		t.Errorf("the state is %s at %d, want %s at 11", st.Phase, st.AppliedSeq, PhaseReady)
	}
	backupPath := filepath.Join(dir, dbName)
	if rows := query(t, backupPath); len(rows) != 2 || rows[0] != "first" || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the two rows of the primary", rows)
	}
}

// testTinyTx returns a transaction of one page that fits the staging tests.
func testTinyTx(seq uint64) segment.Tx {
	data := make([]byte, testPageSize)
	data[0] = byte(seq)
	return segment.Tx{
		Seq:         seq,
		CommitPages: 1,
		Pages:       []segment.Page{{Pgno: 1, Data: data}},
	}
}

// TestStagingFlushFailureDoesNotAdvanceTheFrontier checks that a failed
// staging flush leaves the staged sequence number at the last durable record
// and that the pending baseline only replays what was durable.
func TestStagingFlushFailureDoesNotAdvanceTheFrontier(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: gate.hook})
	ctx := context.Background()
	startTestSnapshot(t, app, primary, "app.db", 3, 10, true)
	gate.wait(t)

	write(t, primary, "second")
	tx11 := transaction(t, primary, 11)
	if err := app.Apply(ctx, tx11); err != nil {
		t.Fatalf("Apply(11): %v", err)
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush(11): %v", err)
	}
	write(t, primary, "third")
	tx12 := transaction(t, primary, 12)
	if err := app.Apply(ctx, tx12); err != nil {
		t.Fatalf("Apply(12): %v", err)
	}
	// The file of the staging log breaks before the barrier.
	app.mu.Lock()
	if app.staging == nil {
		app.mu.Unlock()
		t.Fatal("the staging log is missing")
	}
	if err := app.staging.file.Close(); err != nil {
		app.mu.Unlock()
		t.Fatalf("close the staging file: %v", err)
	}
	app.mu.Unlock()
	if err := app.Flush(ctx); err == nil {
		t.Fatal("Flush succeeded although the staging file is closed")
	}
	if applied, _ := app.AppliedSeq(ctx); applied != 11 {
		t.Errorf("the durable frontier is %d, want 11", applied)
	}
	st, err := readState(app.statePath)
	if err != nil {
		t.Fatalf("readState: %v", err)
	}
	if st.Pending == nil || st.Pending.StagedSeq != 11 {
		t.Errorf("the pending state is %+v, want the staged sequence 11", st.Pending)
	}
	// The verification still finishes and replays only the durable prefix.
	gate.openGate()
	st = waitPendingGone(t, app)
	if st.AppliedSeq != 11 {
		t.Errorf("the replayed state applied %d, want 11", st.AppliedSeq)
	}
	backupPath := filepath.Join(dir, dbName)
	if rows := query(t, backupPath); len(rows) != 2 || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the two durable rows", rows)
	}
}
