package backup

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/relay"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// stagingTestID returns the identity of the staging log of the tests.
func stagingTestID(epoch, baseline uint64) stagingIdentity {
	return stagingIdentity{
		databaseID:  segment.DatabaseID("app.db"),
		epoch:       epoch,
		baselineSeq: baseline,
		pageSize:    testPageSize,
	}
}

// rawStagingRecord encodes one staging record of a transaction.
func rawStagingRecord(t *testing.T, id stagingIdentity, tx segment.Tx) []byte {
	t.Helper()
	seg := testSegment(t, "app.db", id.epoch, tx.Seq, tx)
	rec := make([]byte, 4+len(seg))
	binary.BigEndian.PutUint32(rec[:4], uint32(len(seg)))
	copy(rec[4:], seg)
	return rec
}

// TestStagingRecoveryKeepsOnlyTheCompletePrefix checks that a trailing
// incomplete or corrupt record is truncated and only the durable records are
// recovered.
func TestStagingRecoveryKeepsOnlyTheCompletePrefix(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.db.staging")
	id := stagingTestID(3, 10)
	s, err := createStaging(path, id)
	if err != nil {
		t.Fatalf("createStaging: %v", err)
	}
	if err := s.apply(testTinyTx(11)); err != nil {
		t.Fatalf("apply(11): %v", err)
	}
	if err := s.apply(testTinyTx(12)); err != nil {
		t.Fatalf("apply(12): %v", err)
	}
	if err := s.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	committed := s.committed
	if s.stagedSeq != 12 {
		t.Fatalf("the staging log is at %d, want 12", s.stagedSeq)
	}
	// A transaction that was written into an open record and never flushed
	// is not part of the durable prefix.
	if err := s.apply(testTinyTx(13)); err != nil {
		t.Fatalf("apply(13): %v", err)
	}
	s.close()

	r, err := recoverStaging(path, id)
	if err != nil {
		t.Fatalf("recoverStaging: %v", err)
	}
	if r.stagedSeq != 12 || r.committed != committed {
		t.Errorf("the recovered log is at %d with %d bytes, want 12 and %d", r.stagedSeq, r.committed, committed)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != committed {
		t.Errorf("the recovered file is %d bytes long, want %d", info.Size(), committed)
	}
	if _, _, err := readStagingRecord(r.file, 0, r.committed); err != nil {
		t.Errorf("the first record does not read: %v", err)
	}
	if r.stagedSeq != 12 {
		t.Errorf("the recovered transaction is %d, want 12", r.stagedSeq)
	}
	r.close()

	// A complete-looking trailing record whose checksum is wrong is
	// truncated as well.
	bad := rawStagingRecord(t, id, testTinyTx(13))
	bad[len(bad)-1] ^= 0xff
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open the staging log: %v", err)
	}
	if _, err := f.Write(bad); err != nil {
		t.Fatalf("append the corrupt record: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close the staging log: %v", err)
	}
	r2, err := recoverStaging(path, id)
	if err != nil {
		t.Fatalf("recoverStaging with a corrupt tail: %v", err)
	}
	if r2.stagedSeq != 12 || r2.committed != committed {
		t.Errorf("the recovered log is at %d with %d bytes, want 12 and %d", r2.stagedSeq, r2.committed, committed)
	}
	r2.close()

	// A truncated length prefix is truncated too.
	f, err = os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open the staging log: %v", err)
	}
	if _, err := f.Write([]byte{0, 0, 0}); err != nil {
		t.Fatalf("append the partial length: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close the staging log: %v", err)
	}
	r3, err := recoverStaging(path, id)
	if err != nil {
		t.Fatalf("recoverStaging with a partial length: %v", err)
	}
	if r3.stagedSeq != 12 || r3.committed != committed {
		t.Errorf("the recovered log is at %d with %d bytes, want 12 and %d", r3.stagedSeq, r3.committed, committed)
	}
	r3.close()

	// A staging log of another baseline is not recovered.
	if _, err := recoverStaging(path, stagingTestID(4, 10)); !errors.Is(err, errStagingInvalid) {
		t.Errorf("recoverStaging of another epoch returned %v, want errStagingInvalid", err)
	}
	if _, err := recoverStaging(path, stagingTestID(3, 20)); !errors.Is(err, errStagingInvalid) {
		t.Errorf("recoverStaging of another baseline returned %v, want errStagingInvalid", err)
	}
}

// TestStagingRefusesASequenceGapAndDuplicates checks the sequence rules of
// the staging log.
func TestStagingRefusesASequenceGapAndDuplicates(t *testing.T) {
	dir := t.TempDir()
	s, err := createStaging(filepath.Join(dir, "app.db.staging"), stagingTestID(3, 10))
	if err != nil {
		t.Fatalf("createStaging: %v", err)
	}
	defer s.close()
	if err := s.apply(testTinyTx(12)); err == nil {
		t.Fatal("the staging log accepted the transaction 12 before 11")
	}
	if err := s.apply(testTinyTx(11)); err != nil {
		t.Fatalf("apply(11): %v", err)
	}
	if err := s.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := s.apply(testTinyTx(11)); err != nil {
		t.Fatalf("apply of the duplicate 11: %v", err)
	}
	if s.stagedSeq != 11 {
		t.Errorf("the staging log is at %d, want 11", s.stagedSeq)
	}
	if err := s.apply(testTinyTx(13)); err == nil {
		t.Fatal("the staging log accepted the transaction 13 before 12")
	}
	if s.stagedSeq != 11 {
		t.Errorf("the staging log moved to %d after the gap, want 11", s.stagedSeq)
	}
	// A segment of another identity is refused by the validator.
	other := testSegment(t, "app.db", 4, 11, testTinyTx(11))
	seg, err := segment.Read(bytesReader(other))
	if err != nil {
		t.Fatalf("segment.Read: %v", err)
	}
	if err := stagingTestID(3, 10).validateSegment(seg); !errors.Is(err, errStagingInvalid) {
		t.Errorf("validateSegment of another epoch returned %v, want errStagingInvalid", err)
	}
}

// TestStagingBoundsAndDiskMarginRefuseTheIncrement checks the bounds of the
// staging log: a full log or a volume without free space refuses the
// transaction and keeps the staged sequence number.
func TestStagingBoundsAndDiskMarginRefuseTheIncrement(t *testing.T) {
	oldMax, oldFree := stagingMaxBytes, stagingMinFreeBytes
	defer func() {
		stagingMaxBytes, stagingMinFreeBytes = oldMax, oldFree
	}()

	t.Run("the size bound", func(t *testing.T) {
		dir := t.TempDir()
		s, err := createStaging(filepath.Join(dir, "app.db.staging"), stagingTestID(3, 10))
		if err != nil {
			t.Fatalf("createStaging: %v", err)
		}
		defer s.close()
		if err := s.apply(testTinyTx(11)); err != nil {
			t.Fatalf("apply(11): %v", err)
		}
		if err := s.flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		committed := s.committed
		stagingMaxBytes = committed + 100
		err = s.apply(testTinyTx(12))
		if !errors.Is(err, errStagingFull) {
			t.Fatalf("apply(12) returned %v, want errStagingFull", err)
		}
		if s.stagedSeq != 11 || s.committed != committed {
			t.Errorf("the staging log is at %d with %d bytes, want 11 and %d", s.stagedSeq, s.committed, committed)
		}
	})

	t.Run("the free space margin", func(t *testing.T) {
		dir := t.TempDir()
		s, err := createStaging(filepath.Join(dir, "app.db.staging"), stagingTestID(3, 10))
		if err != nil {
			t.Fatalf("createStaging: %v", err)
		}
		defer s.close()
		stagingMinFreeBytes = 1 << 62
		err = s.apply(testTinyTx(11))
		if !errors.Is(err, errStagingFull) {
			t.Fatalf("apply(11) returned %v, want errStagingFull", err)
		}
		if s.stagedSeq != 10 || s.committed != 0 {
			t.Errorf("the staging log moved to %d with %d bytes, want 10 and 0", s.stagedSeq, s.committed)
		}
	})
}

// TestApplierRefusesAnIncrementBeyondTheStagingBound checks that a full
// staging log stops the durable frontier and makes the apply wait until the
// pending baseline releases the staging log.
func TestApplierRefusesAnIncrementBeyondTheStagingBound(t *testing.T) {
	oldMax := stagingMaxBytes
	defer func() { stagingMaxBytes = oldMax }()
	stagingMaxBytes = 1

	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	gate := newTestGate(t, nil)
	app := newTestApplierWithOptions(t, dir, "app.db", relay.Options{Verify: true, CheckIntegrity: gate.hook})
	ctx := context.Background()
	startTestSnapshot(t, app, primary, "app.db", 3, 10, true)
	gate.wait(t)

	write(t, primary, "second")
	done := make(chan error, 1)
	go func() { done <- app.Apply(ctx, transaction(t, primary, 11)) }()
	if !waitFor(t, func() bool { return app.statusSnapshot().applyErrors == 1 }) {
		t.Fatalf("the applier counted %d apply errors, want 1", app.statusSnapshot().applyErrors)
	}
	if applied, _ := app.AppliedSeq(ctx); applied != 10 {
		t.Errorf("the durable frontier is %d, want the baseline 10", applied)
	}
	st, err := readState(app.statePath)
	if err != nil {
		t.Fatalf("readState: %v", err)
	}
	if st.Pending == nil || st.Pending.StagedSeq != 10 {
		t.Errorf("the pending state is %+v, want the staged sequence 10", st.Pending)
	}
	select {
	case err := <-done:
		t.Fatalf("Apply returned %v while the staging log is full", err)
	case <-time.After(100 * time.Millisecond):
	}

	// The pending baseline completes with its baseline: the waiting apply
	// continues directly into the assembled database.
	gate.openGate()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Apply did not continue after the staging log was released")
	}
	if err := app.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	st = waitPendingGone(t, app)
	if st.AppliedSeq != 11 {
		t.Errorf("the state applied %d, want 11", st.AppliedSeq)
	}
	backupPath := filepath.Join(dir, dbName)
	if rows := query(t, backupPath); len(rows) != 2 || rows[0] != "first" || rows[1] != "second" {
		t.Errorf("the backup holds %v, want the two rows of the primary", rows)
	}
}
