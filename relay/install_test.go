package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// testState is the state file of a role in the tests.
type testState struct {
	Common
}

// testSnapshot returns deterministic bytes and the manifest of a snapshot.
func testSnapshot(t *testing.T, name string, size int, pageSize uint32) ([]byte, protocol.SnapshotMeta) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*131 + i>>8)
	}
	meta := protocol.SnapshotMeta{
		FormatVersion: 1,
		DatabaseID:    segment.DatabaseID(name),
		StreamID:      1,
		Epoch:         4,
		BaselineSeq:   10,
		PageSize:      pageSize,
		Bytes:         uint64(size),
		Checksum:      sha256.Sum256(data),
	}
	return data, meta
}

// writeLane writes bytes [from, to) of the range of a lane of the snapshot.
func writeLane(t *testing.T, w protocol.SnapshotWriter, data []byte, lane, lanes int, from, to uint64) {
	t.Helper()
	const chunk = 64 << 10
	start, end := protocol.LaneRange(uint64(len(data)), uint8(lane), uint8(lanes))
	if from < start || to > end || from > to {
		t.Fatalf("the lane %d holds [%d, %d), want [%d, %d)", lane, from, to, start, end)
	}
	for pos := from; pos < to; pos += chunk {
		n := uint64(chunk)
		if to-pos < n {
			n = to - pos
		}
		if _, err := w.WriteAt(data[pos:pos+n], int64(pos)); err != nil {
			t.Fatalf("WriteAt(%d, %d): %v", pos, n, err)
		}
	}
}

// writeAllLanes writes the whole file with the lanes concurrently.
func writeAllLanes(t *testing.T, w protocol.SnapshotWriter, data []byte, lanes int, tamper bool) {
	t.Helper()
	const chunk = 64 << 10
	size := uint64(len(data))
	var wg sync.WaitGroup
	errs := make(chan error, lanes)
	for lane := 0; lane < lanes; lane++ {
		start, end := protocol.LaneRange(size, uint8(lane), uint8(lanes))
		wg.Add(1)
		go func(lane int, start, end uint64) {
			defer wg.Done()
			for pos := start; pos < end; pos += chunk {
				n := uint64(chunk)
				if end-pos < n {
					n = end - pos
				}
				part := append([]byte(nil), data[pos:pos+n]...)
				if tamper && lane == 0 && pos == start {
					part[0] ^= 0xff
				}
				if _, err := w.WriteAt(part, int64(pos)); err != nil {
					errs <- err
					return
				}
			}
		}(lane, start, end)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("WriteAt: %v", err)
	}
}

// TestCommitSnapshotInstallsTheSnapshot checks that the lanes write the file
// concurrently and that the commit replaces the database and writes the
// state.
func TestCommitSnapshotInstallsTheSnapshot(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	if err := os.WriteFile(dbPath, []byte("the old database"), 0o644); err != nil {
		t.Fatalf("write the old database: %v", err)
	}
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	data, meta := testSnapshot(t, "app.db", 1<<20, 512)
	inst := NewInstaller(dir, dbPath, statePath, state, Options{})
	ctx := context.Background()
	w, err := inst.BeginSnapshot(ctx, meta, 4)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	writeAllLanes(t, w, data, 4, false)
	for lane := 0; lane < 4; lane++ {
		start, end := protocol.LaneRange(uint64(len(data)), uint8(lane), 4)
		if got := w.Received()[lane]; got != end-start {
			t.Errorf("the lane %d received %d bytes, want %d", lane, got, end-start)
		}
	}
	if err := inst.CommitSnapshot(ctx); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Error("the database does not hold the bytes of the snapshot")
	}
	var installed testState
	if err := ReadState(statePath, &installed); err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if installed.Phase != PhaseReady {
		t.Errorf("the phase is %q, want %q", installed.Phase, PhaseReady)
	}
	if installed.AppliedSeq != meta.BaselineSeq || installed.Epoch != meta.Epoch {
		t.Errorf("the state holds the sequence %d and the epoch %d, want %d and %d",
			installed.AppliedSeq, installed.Epoch, meta.BaselineSeq, meta.Epoch)
	}
	if installed.SnapshotBytes != meta.Bytes {
		t.Errorf("the state holds the snapshot size %d, want %d", installed.SnapshotBytes, meta.Bytes)
	}
	if installed.SnapshotSHA256 != hex.EncodeToString(meta.Checksum[:]) {
		t.Errorf("the state holds the checksum %q, want %x", installed.SnapshotSHA256, meta.Checksum)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed: %v", path, err)
		}
	}
}

// TestCommitSnapshotRefusesABrokenSnapshot checks that a snapshot that does
// not match the manifest is not installed and leaves the database and the
// state alone.
func TestCommitSnapshotRefusesABrokenSnapshot(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T) ([]byte, protocol.SnapshotMeta, func(t *testing.T, w protocol.SnapshotWriter, data []byte))
	}{
		{
			name: "a byte that was tampered",
			build: func(t *testing.T) ([]byte, protocol.SnapshotMeta, func(t *testing.T, w protocol.SnapshotWriter, data []byte)) {
				data, meta := testSnapshot(t, "app.db", 256<<10, 512)
				return data, meta, func(t *testing.T, w protocol.SnapshotWriter, data []byte) {
					writeAllLanes(t, w, data, 4, true)
				}
			},
		},
		{
			name: "a lane that is not complete",
			build: func(t *testing.T) ([]byte, protocol.SnapshotMeta, func(t *testing.T, w protocol.SnapshotWriter, data []byte)) {
				data, meta := testSnapshot(t, "app.db", 256<<10, 512)
				return data, meta, func(t *testing.T, w protocol.SnapshotWriter, data []byte) {
					start, _ := protocol.LaneRange(uint64(len(data)), 0, 4)
					writeLane(t, w, data, 0, 4, start, start+1024)
				}
			},
		},
		{
			name: "a manifest without a page size",
			build: func(t *testing.T) ([]byte, protocol.SnapshotMeta, func(t *testing.T, w protocol.SnapshotWriter, data []byte)) {
				data, meta := testSnapshot(t, "app.db", 256<<10, 0)
				return data, meta, func(t *testing.T, w protocol.SnapshotWriter, data []byte) {
					writeAllLanes(t, w, data, 4, false)
				}
			},
		},
		{
			name: "a size that the page size does not divide",
			build: func(t *testing.T) ([]byte, protocol.SnapshotMeta, func(t *testing.T, w protocol.SnapshotWriter, data []byte)) {
				data, meta := testSnapshot(t, "app.db", 100, 64)
				return data, meta, func(t *testing.T, w protocol.SnapshotWriter, data []byte) {
					writeAllLanes(t, w, data, 4, false)
				}
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "app.db")
			statePath := filepath.Join(dir, "state.json")
			const oldDB = "the old database"
			if err := os.WriteFile(dbPath, []byte(oldDB), 0o644); err != nil {
				t.Fatalf("write the old database: %v", err)
			}
			state := &testState{Common: Common{
				Version:    Version,
				Phase:      PhaseReady,
				DatabaseID: "app.db",
				StreamID:   1,
				AppliedSeq: 3,
			}}
			if err := WriteState(statePath, state); err != nil {
				t.Fatalf("WriteState: %v", err)
			}
			beforeState, err := os.ReadFile(statePath)
			if err != nil {
				t.Fatalf("read the state: %v", err)
			}
			data, meta, write := c.build(t)
			inst := NewInstaller(dir, dbPath, statePath, state, Options{})
			w, err := inst.BeginSnapshot(context.Background(), meta, 4)
			if err != nil {
				t.Fatalf("BeginSnapshot: %v", err)
			}
			write(t, w, data)
			if err := inst.CommitSnapshot(context.Background()); err == nil {
				t.Fatal("the broken snapshot was installed")
			}
			got, err := os.ReadFile(dbPath)
			if err != nil {
				t.Fatalf("read the database: %v", err)
			}
			if string(got) != oldDB {
				t.Errorf("the database is %q, want %q", got, oldDB)
			}
			afterState, err := os.ReadFile(statePath)
			if err != nil {
				t.Fatalf("read the state: %v", err)
			}
			if !bytes.Equal(afterState, beforeState) {
				t.Errorf("the state changed to %s, want %s", afterState, beforeState)
			}
			for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("%s was not removed: %v", path, err)
				}
			}
		})
	}
}

// TestTheInstallerResumesAPartialSnapshot checks that a partial snapshot and
// its resume record survive a restart, that Recover keeps them and that the
// next run continues from the recorded prefixes.
func TestTheInstallerResumesAPartialSnapshot(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	const lanes = 4
	const size = 12 << 20
	data, meta := testSnapshot(t, "app.db", size, 512)
	ctx := context.Background()

	// The first run writes 8 MiB and stops: the resume record is flushed.
	first := NewInstaller(dir, dbPath, statePath, state, Options{})
	w, err := first.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	for lane := 0; lane < lanes; lane++ {
		start, _ := protocol.LaneRange(uint64(len(data)), uint8(lane), uint8(lanes))
		writeLane(t, w, data, lane, lanes, start, start+2<<20)
	}
	if _, err := os.Stat(dbPath + ".new.resume"); err != nil {
		t.Fatalf("the resume record was not written: %v", err)
	}
	rec, err := readResumeRecord(dbPath + ".new.resume")
	if err != nil {
		t.Fatalf("readResumeRecord: %v", err)
	}
	if rec.Lanes != lanes {
		t.Fatalf("the resume record names %d lanes, want %d", rec.Lanes, lanes)
	}
	for lane, got := range rec.Received {
		if got != 2<<20 {
			t.Errorf("the resume record holds %d bytes for lane %d, want %d", got, lane, 2<<20)
		}
	}

	// The process is gone: no method of the first installer runs any more.
	if err := first.snap.file.Close(); err != nil {
		t.Fatalf("close the file of the first run: %v", err)
	}
	reopened := &testState{}
	if err := ReadState(statePath, reopened); err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	second := NewInstaller(dir, dbPath, statePath, reopened, Options{})
	if err := second.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("Recover removed %s: %v", path, err)
		}
	}
	resume, ok := second.ResumeSnapshot()
	if !ok {
		t.Fatal("the installer does not resume the partial snapshot")
	}
	if resume.Meta != meta || resume.Lanes != lanes {
		t.Fatalf("the resume state is the manifest %+v and %d lanes, want %+v and %d", resume.Meta, resume.Lanes, meta, lanes)
	}
	for lane, got := range resume.Received {
		if got != 2<<20 {
			t.Errorf("the resume state holds %d bytes for lane %d, want %d", got, lane, 2<<20)
		}
	}

	w2, err := second.BeginSnapshot(ctx, meta, lanes)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	for lane, got := range w2.Received() {
		if got != 2<<20 {
			t.Errorf("the writer holds %d bytes for lane %d, want %d", got, lane, 2<<20)
		}
	}
	for lane := 0; lane < lanes; lane++ {
		start, _ := protocol.LaneRange(uint64(len(data)), uint8(lane), uint8(lanes))
		writeLane(t, w2, data, lane, lanes, start+2<<20, start+3<<20)
	}
	if err := second.CommitSnapshot(ctx); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Error("the resumed snapshot was not installed")
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed: %v", path, err)
		}
	}
}

// TestTheInstallerResumesWhenTheLastLaneHoldsNoBytes checks that a partial
// snapshot whose trailing lanes did not write yet is kept: those lanes do not
// extend the file to the start of their ranges.
func TestTheInstallerResumesWhenTheLastLaneHoldsNoBytes(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	const lanes = 4
	data, meta := testSnapshot(t, "app.db", 2048, 512)
	rec := snapshotResumeRecord{
		FormatVersion: meta.FormatVersion,
		DatabaseID:    hex.EncodeToString(meta.DatabaseID[:]),
		StreamID:      meta.StreamID,
		Epoch:         meta.Epoch,
		BaselineSeq:   meta.BaselineSeq,
		PageSize:      meta.PageSize,
		Bytes:         meta.Bytes,
		Checksum:      hex.EncodeToString(meta.Checksum[:]),
		Lanes:         lanes,
		Received:      []uint64{512, 0, 0, 0},
	}
	if err := writeJSONFile(dbPath+".new.resume", rec); err != nil {
		t.Fatalf("write the resume record: %v", err)
	}
	if err := os.WriteFile(dbPath+".new", data[:512], 0o644); err != nil {
		t.Fatalf("write the partial file: %v", err)
	}
	inst := NewInstaller(dir, dbPath, statePath, state, Options{})
	if err := inst.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	resume, ok := inst.ResumeSnapshot()
	if !ok {
		t.Fatal("the installer does not resume the partial snapshot with a trailing lane without bytes")
	}
	if resume.Meta != meta || resume.Lanes != lanes {
		t.Fatalf("the resume state is the manifest %+v and %d lanes, want %+v and %d", resume.Meta, resume.Lanes, meta, lanes)
	}
	if len(resume.Received) != lanes || resume.Received[0] != 512 {
		t.Fatalf("the resume state holds %v, want [512 0 0 0]", resume.Received)
	}
	for lane := 1; lane < lanes; lane++ {
		if resume.Received[lane] != 0 {
			t.Errorf("the resume state holds %d bytes for lane %d, want 0", resume.Received[lane], lane)
		}
	}
	w, err := inst.BeginSnapshot(context.Background(), meta, lanes)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	inst.Abort()
	if got := w.Received(); len(got) != lanes || got[0] != 512 {
		t.Fatalf("the writer holds %v, want [512 0 0 0]", got)
	}
}

// TestRecoverRemovesAnInvalidPartialSnapshot checks that a file without a
// valid resume record is not kept by Recover.
func TestRecoverRemovesAnInvalidPartialSnapshot(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	if err := os.WriteFile(dbPath+".new", []byte("the bytes of a snapshot"), 0o644); err != nil {
		t.Fatalf("write the partial file: %v", err)
	}
	if err := os.WriteFile(dbPath+".new.resume", []byte("not a resume record"), 0o644); err != nil {
		t.Fatalf("write the resume record: %v", err)
	}
	inst := NewInstaller(dir, dbPath, statePath, state, Options{})
	if err := inst.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if _, ok := inst.ResumeSnapshot(); ok {
		t.Error("the installer resumes a partial snapshot without a valid record")
	}
	for _, path := range []string{dbPath + ".new", dbPath + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed: %v", path, err)
		}
	}
}

// TestBeginSnapshotDiscardsAResumeOfAnotherSnapshot checks that a resume
// state of another manifest or another number of lanes is not continued.
func TestBeginSnapshotDiscardsAResumeOfAnotherSnapshot(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	data, meta := testSnapshot(t, "app.db", 2048, 512)
	const oldLanes = 4
	rec := snapshotResumeRecord{
		FormatVersion: meta.FormatVersion,
		DatabaseID:    hex.EncodeToString(meta.DatabaseID[:]),
		StreamID:      meta.StreamID,
		Epoch:         meta.Epoch,
		BaselineSeq:   meta.BaselineSeq,
		PageSize:      meta.PageSize,
		Bytes:         meta.Bytes,
		Checksum:      hex.EncodeToString(meta.Checksum[:]),
		Lanes:         oldLanes,
		Received:      []uint64{512, 512, 512, 512},
	}
	if err := writeJSONFile(dbPath+".new.resume", rec); err != nil {
		t.Fatalf("write the resume record: %v", err)
	}
	if err := os.WriteFile(dbPath+".new", data, 0o644); err != nil {
		t.Fatalf("write the partial file: %v", err)
	}
	ctx := context.Background()

	// A different number of lanes starts over with an empty writer.
	inst := NewInstaller(dir, dbPath, statePath, state, Options{})
	w, err := inst.BeginSnapshot(ctx, meta, 8)
	if err != nil {
		t.Fatalf("BeginSnapshot with other lanes: %v", err)
	}
	for lane, got := range w.Received() {
		if got != 0 {
			t.Errorf("the writer holds %d bytes for lane %d, want 0", got, lane)
		}
	}
	inst.Abort()

	// Write the record again and start with another manifest.
	if err := writeJSONFile(dbPath+".new.resume", rec); err != nil {
		t.Fatalf("write the resume record: %v", err)
	}
	if err := os.WriteFile(dbPath+".new", data, 0o644); err != nil {
		t.Fatalf("write the partial file: %v", err)
	}
	other := meta
	other.Epoch++
	inst2 := NewInstaller(dir, dbPath, statePath, state, Options{})
	w2, err := inst2.BeginSnapshot(ctx, other, oldLanes)
	if err != nil {
		t.Fatalf("BeginSnapshot with another manifest: %v", err)
	}
	for lane, got := range w2.Received() {
		if got != 0 {
			t.Errorf("the writer holds %d bytes for lane %d, want 0", got, lane)
		}
	}
	inst2.Abort()
}

// TestAFlushFailureFailsTheWriteAndRollsBack checks that a write whose
// resume record cannot be persisted fails and does not advance the bytes the
// writer holds.
func TestAFlushFailureFailsTheWriteAndRollsBack(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	statePath := filepath.Join(dir, "state.json")
	state := &testState{Common: Common{
		Version:    Version,
		Phase:      PhaseReady,
		DatabaseID: "app.db",
		StreamID:   1,
		AppliedSeq: 3,
	}}
	if err := WriteState(statePath, state); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	data, meta := testSnapshot(t, "app.db", snapshotFlushBytes+4096, 4096)
	inst := NewInstaller(dir, dbPath, statePath, state, Options{})
	ctx := context.Background()
	w, err := inst.BeginSnapshot(ctx, meta, 4)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	resumePath := dbPath + ".new.resume"
	if err := os.Remove(resumePath); err != nil {
		t.Fatalf("remove the resume record: %v", err)
	}
	if err := os.Mkdir(resumePath, 0o755); err != nil {
		t.Fatalf("replace the resume record with a directory: %v", err)
	}
	if _, err := w.WriteAt(data, 0); err == nil {
		t.Fatal("the write succeeded although the resume record could not be written")
	}
	for lane, got := range w.Received() {
		if got != 0 {
			t.Errorf("the writer holds %d bytes for lane %d after the failed write, want 0", got, lane)
		}
	}
	if err := os.Remove(resumePath); err != nil {
		t.Fatalf("remove the directory: %v", err)
	}
	if _, err := w.WriteAt(data, 0); err != nil {
		t.Fatalf("the retry of the write: %v", err)
	}
	if err := inst.CommitSnapshot(ctx); err != nil {
		t.Fatalf("CommitSnapshot: %v", err)
	}
	got, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Error("the database does not hold the bytes of the snapshot")
	}
}
