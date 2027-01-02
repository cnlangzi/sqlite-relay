package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// sealTestInstaller prepares an installer, a state and an old database.
func sealTestInstaller(t *testing.T, opts Options) (*Installer, string, string, *testState) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	if err := os.WriteFile(dbPath, []byte("the old database"), 0o644); err != nil {
		t.Fatalf("write the old database: %v", err)
	}
	st := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, st); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	return NewInstaller(dir, dbPath, statePath, st, opts), dbPath, statePath, st
}

// sealTestSnapshot writes the whole snapshot and seals it.
func sealTestSnapshot(t *testing.T, inst *Installer, data []byte, meta protocol.SnapshotMeta, lanes int) {
	t.Helper()
	w, err := inst.BeginSnapshot(context.Background(), meta, lanes)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	writeAllLanes(t, w, data, lanes, false)
	if err := inst.Seal(context.Background()); err != nil {
		t.Fatalf("Seal: %v", err)
	}
}

// TestSealPreparesVerifiesAndPromotesASnapshot checks the staged installer
// API: Seal keeps the complete file without checking it, PrepareSealed runs
// Prepare, VerifySealed runs the integrity check and PromoteSealed replaces
// the database.
func TestSealPreparesVerifiesAndPromotesASnapshot(t *testing.T) {
	var prepares, verifies atomic.Int64
	opts := Options{
		Prepare: func(f *os.File, meta protocol.SnapshotMeta) error {
			prepares.Add(1)
			head := make([]byte, 1)
			if _, err := f.ReadAt(head, 0); err != nil {
				return err
			}
			head[0] = 0x5a
			if _, err := f.WriteAt(head, 0); err != nil {
				return err
			}
			return nil
		},
		Verify: true,
		CheckIntegrity: func(ctx context.Context, path string) error {
			verifies.Add(1)
			if _, err := os.Stat(path); err != nil {
				return err
			}
			return ctx.Err()
		},
	}
	inst, dbPath, statePath, st := sealTestInstaller(t, opts)
	data, meta := testSnapshot(t, "app.db", 1<<20, 512)
	ctx := context.Background()
	w, err := inst.BeginSnapshot(ctx, meta, 4)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	writeAllLanes(t, w, data, 4, false)

	if err := inst.Seal(ctx); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if got := prepares.Load(); got != 0 {
		t.Errorf("Seal called Prepare %d times, want none", got)
	}
	if got := verifies.Load(); got != 0 {
		t.Errorf("Seal called the integrity check %d times, want none", got)
	}
	sealed, ok := inst.SealedSnapshot()
	if !ok || sealed != meta {
		t.Fatalf("SealedSnapshot is %+v and %v, want %+v", sealed, ok, meta)
	}
	if !inst.HasSnapshot() {
		t.Error("the installer has no snapshot after the seal")
	}
	if _, ok := inst.ResumeSnapshot(); ok {
		t.Error("the installer resumes a sealed snapshot as a partial download")
	}
	if _, err := inst.BeginSnapshot(ctx, meta, 4); err == nil {
		t.Error("the installer started a second snapshot while one is sealed")
	}
	if got := mustFile(t, dbPath); string(got) != "the old database" {
		t.Errorf("the database is %q before the promotion, want the old database", got)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("%s is missing after the seal: %v", path, err)
		}
	}

	original := hex.EncodeToString(meta.Checksum[:])
	if err := inst.VerifyChecksum(ctx, original); err != nil {
		t.Fatalf("VerifyChecksum of the sealed snapshot: %v", err)
	}
	if err := inst.VerifyChecksum(ctx, "0000"); err == nil {
		t.Error("VerifyChecksum accepted a wrong checksum")
	}
	if err := inst.PrepareSealed(ctx); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	if got := prepares.Load(); got != 1 {
		t.Errorf("PrepareSealed called Prepare %d times, want 1", got)
	}
	if err := inst.VerifySealed(ctx); err != nil {
		t.Fatalf("VerifySealed: %v", err)
	}
	if got := verifies.Load(); got != 1 {
		t.Errorf("VerifySealed called the integrity check %d times, want 1", got)
	}
	sum, err := inst.ChecksumSealed(ctx)
	if err != nil {
		t.Fatalf("ChecksumSealed: %v", err)
	}
	if sum == original {
		t.Error("the checksum did not change after Prepare")
	}
	if err := inst.PromoteSealed(ctx, sum); err != nil {
		t.Fatalf("PromoteSealed: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if len(got) != len(data) || got[0] != 0x5a || !bytes.Equal(got[1:], data[1:]) {
		t.Error("the database does not hold the prepared snapshot")
	}
	if inst.HasSnapshot() {
		t.Error("the installer still holds a snapshot after the promotion")
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed by the promotion: %v", path, err)
		}
	}
	var installed testState
	if err := ReadState(statePath, &installed); err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if installed.Phase != PhaseReady || installed.AppliedSeq != meta.BaselineSeq || installed.Epoch != meta.Epoch {
		t.Errorf("the state is %s at %d in epoch %d, want %s at %d in epoch %d",
			installed.Phase, installed.AppliedSeq, installed.Epoch, PhaseReady, meta.BaselineSeq, meta.Epoch)
	}
	if installed.SnapshotSHA256 != sum {
		t.Errorf("the state holds the checksum %q, want %q", installed.SnapshotSHA256, sum)
	}
	if st.Phase != PhaseReady {
		t.Errorf("the installer state is %s, want %s", st.Phase, PhaseReady)
	}
}

// mustFile returns the bytes of a file or fails the test.
func mustFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

// TestSealRefusesAnIncompleteLane checks that a sealed snapshot has to hold
// every lane and that the broken snapshot is removed.
func TestSealRefusesAnIncompleteLane(t *testing.T) {
	inst, dbPath, _, _ := sealTestInstaller(t, Options{})
	data, meta := testSnapshot(t, "app.db", 256<<10, 512)
	w, err := inst.BeginSnapshot(context.Background(), meta, 4)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	start, end := protocol.LaneRange(uint64(len(data)), 0, 4)
	writeLane(t, w, data, 0, 4, start, end-1)
	if err := inst.Seal(context.Background()); err == nil {
		t.Fatal("Seal accepted a lane that is not complete")
	}
	if inst.HasSnapshot() {
		t.Error("the installer keeps a snapshot after a failed seal")
	}
	if got := mustFile(t, dbPath); string(got) != "the old database" {
		t.Errorf("the database is %q, want the old database", got)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed after the failed seal: %v", path, err)
		}
	}
}

// TestVerifySealedHonorsVerifyAndCancel checks the gate of the integrity
// check and that a verification returns when its context ends even when the
// check itself does not watch the context.
func TestVerifySealedHonorsVerifyAndCancel(t *testing.T) {
	var calls atomic.Int64
	inst, _, _, _ := sealTestInstaller(t, Options{Verify: false, CheckIntegrity: func(ctx context.Context, path string) error {
		calls.Add(1)
		return errors.New("the check may not run")
	}})
	data, meta := testSnapshot(t, "app.db", 64<<10, 512)
	sealTestSnapshot(t, inst, data, meta, 2)
	if err := inst.PrepareSealed(context.Background()); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	if err := inst.VerifySealed(context.Background()); err != nil {
		t.Fatalf("VerifySealed with Verify=false: %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Errorf("VerifySealed called the integrity check %d times while Verify is false, want none", got)
	}
	if err := inst.PromoteSealed(context.Background(), checksumFile(t, inst.dbPath+".new")); err != nil {
		t.Fatalf("PromoteSealed: %v", err)
	}

	block := make(chan struct{})
	defer close(block)
	inst2, _, _, _ := sealTestInstaller(t, Options{Verify: true, CheckIntegrity: func(ctx context.Context, path string) error {
		<-block
		return nil
	}})
	sealTestSnapshot(t, inst2, data, meta, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := inst2.VerifySealed(ctx)
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifySealed returned %v, want the context error", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("VerifySealed waited %s for the blocked check", d)
	}
}

// checksumFile returns the hex SHA-256 of a file.
func checksumFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// TestVerificationFailureLeavesTheDatabaseAndTheStateUntouched checks that a
// failing integrity check does not promote the snapshot.
func TestVerificationFailureLeavesTheDatabaseAndTheStateUntouched(t *testing.T) {
	failure := errors.New("integrity_check reported damage")
	inst, dbPath, statePath, _ := sealTestInstaller(t, Options{Verify: true, CheckIntegrity: func(ctx context.Context, path string) error {
		return failure
	}})
	stateBefore := mustFile(t, statePath)
	data, meta := testSnapshot(t, "app.db", 64<<10, 512)
	sealTestSnapshot(t, inst, data, meta, 2)
	if err := inst.PrepareSealed(context.Background()); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	if err := inst.VerifySealed(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("VerifySealed returned %v, want %v", err, failure)
	}
	if got := mustFile(t, dbPath); string(got) != "the old database" {
		t.Errorf("the database is %q, want the old database", got)
	}
	if got := mustFile(t, statePath); !bytes.Equal(got, stateBefore) {
		t.Error("the state changed after the failed verification")
	}
	inst.DiscardSnapshot()
	if inst.HasSnapshot() {
		t.Error("DiscardSnapshot kept the sealed snapshot")
	}
}

// TestCommitSnapshotUsesTheConfiguredIntegrityCheck checks the sync path used
// by the slave and by the full mode.
func TestCommitSnapshotUsesTheConfiguredIntegrityCheck(t *testing.T) {
	failure := errors.New("the check failed")
	var paths []string
	opts := Options{Verify: true, CheckIntegrity: func(ctx context.Context, path string) error {
		paths = append(paths, path)
		return failure
	}}
	inst, dbPath, statePath, _ := sealTestInstaller(t, opts)
	stateBefore := mustFile(t, statePath)
	data, meta := testSnapshot(t, "app.db", 64<<10, 512)
	w, err := inst.BeginSnapshot(context.Background(), meta, 2)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	writeAllLanes(t, w, data, 2, false)
	if err := inst.CommitSnapshot(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("CommitSnapshot returned %v, want %v", err, failure)
	}
	if len(paths) != 1 || paths[0] != dbPath+".new" {
		t.Errorf("the integrity check saw the paths %v, want [%s]", paths, dbPath+".new")
	}
	if got := mustFile(t, dbPath); string(got) != "the old database" {
		t.Errorf("the database is %q, want the old database", got)
	}
	if got := mustFile(t, statePath); !bytes.Equal(got, stateBefore) {
		t.Error("the state changed after a failed CommitSnapshot")
	}
}

// TestLoadSealedAdoptsACompleteSnapshotAfterARestart checks that a sealed
// snapshot survives a restart and that Recover keeps it.
func TestLoadSealedAdoptsACompleteSnapshotAfterARestart(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	st := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, st); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	if err := os.WriteFile(dbPath, []byte("the old database"), 0o644); err != nil {
		t.Fatalf("write the old database: %v", err)
	}
	first := NewInstaller(dir, dbPath, statePath, st, Options{})
	data, meta := testSnapshot(t, "app.db", 64<<10, 512)
	sealTestSnapshot(t, first, data, meta, 2)

	reopened := &testState{}
	if err := ReadState(statePath, reopened); err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	second := NewInstaller(dir, dbPath, statePath, reopened, Options{})
	if err := second.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	adopted, ok := second.LoadSealed()
	if !ok || adopted != meta {
		t.Fatalf("LoadSealed is %+v and %v, want %+v", adopted, ok, meta)
	}
	if err := second.PrepareSealed(context.Background()); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	sum, err := second.ChecksumSealed(context.Background())
	if err != nil {
		t.Fatalf("ChecksumSealed: %v", err)
	}
	if err := second.VerifyChecksum(context.Background(), hex.EncodeToString(meta.Checksum[:])); err != nil {
		t.Fatalf("VerifyChecksum of the adopted snapshot: %v", err)
	}
	if err := second.PromoteSealed(context.Background(), sum); err != nil {
		t.Fatalf("PromoteSealed: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Error("the adopted snapshot was not installed")
	}
}

// TestRecoverFinishesAPromotionWhoseRenameDidNotHappen checks the crash point
// between the installing state and the rename of a sealed snapshot.
func TestRecoverFinishesAPromotionWhoseRenameDidNotHappen(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	if err := os.WriteFile(dbPath, []byte("the old database"), 0o644); err != nil {
		t.Fatalf("write the old database: %v", err)
	}
	st := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, st); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	data, meta := testSnapshot(t, "app.db", 64<<10, 512)
	first := NewInstaller(dir, dbPath, statePath, st, Options{})
	sealTestSnapshot(t, first, data, meta, 2)
	if err := first.PrepareSealed(context.Background()); err != nil {
		t.Fatalf("PrepareSealed: %v", err)
	}
	sum, err := first.ChecksumSealed(context.Background())
	if err != nil {
		t.Fatalf("ChecksumSealed: %v", err)
	}
	// The process stopped after the installing state was written and before
	// the rename.
	st.Phase = PhaseInstalling
	st.StreamID = meta.StreamID
	st.Epoch = meta.Epoch
	st.AppliedSeq = meta.BaselineSeq
	st.PageSize = meta.PageSize
	st.SnapshotBytes = meta.Bytes
	st.SnapshotSHA256 = sum
	if err := WriteState(statePath, st); err != nil {
		t.Fatalf("WriteState: %v", err)
	}

	reopened := &testState{}
	if err := ReadState(statePath, reopened); err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	second := NewInstaller(dir, dbPath, statePath, reopened, Options{})
	if err := second.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Error("Recover did not install the sealed snapshot")
	}
	if reopened.Phase != PhaseReady {
		t.Errorf("the phase after the recovery is %s, want %s", reopened.Phase, PhaseReady)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed by the recovery: %v", path, err)
		}
	}
}
