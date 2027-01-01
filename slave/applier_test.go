package slave

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/relay"
)

// TestApplierWritesTheStreamIntoTheLog checks that the transactions of the
// stream end up in the log of the replica and that the business reads them.
func TestApplierWritesTheStreamIntoTheLog(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	before := logSize(t, app.walPath)
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	if err := app.Apply(context.Background(), tx); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The log of the replica holds the frames of the transaction.
	after := logSize(t, app.walPath)
	if after <= before {
		t.Fatalf("the log of the replica is %d bytes long, it was %d bytes long", after, before)
	}

	// The business reads the transaction.
	rows := query(t, app.dbPath)
	want := []string{"first", "second"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestTheReplicaStaysInTheWALMode checks that the replica is a database in
// the write-ahead log mode after the baseline was installed.
//
// SQLite only reads the log next to the database when the header of the
// database says that the database is in that mode.
func TestTheReplicaStaysInTheWALMode(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	head := readHeader(t, app.dbPath)
	if head[headerWriteVersion] != 2 || head[headerReadVersion] != 2 {
		t.Errorf("the header of the replica names the versions %d and %d, want 2 and 2", head[headerWriteVersion], head[headerReadVersion])
	}
}

// TestTheReaderNeverSeesHalfATransaction checks that a reader of the replica
// sees whole transactions while the applier writes to it.
func TestTheReaderNeverSeesHalfATransaction(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	addCounter(t, primary)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	// The business holds a connection to the replica while the applier
	// writes the transactions of the stream.
	reader, err := sql.Open("sqlite3", "file:"+app.dbPath+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open the replica: %v", err)
	}
	defer func() { _ = reader.Close() }()
	reader.SetMaxOpenConns(1)

	done := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			n, count, err := readCounter(reader)
			if err != nil {
				done <- err
				return
			}
			if n != count-1 {
				done <- fmt.Errorf("the counter is %d and the table holds %d rows", n, count)
				return
			}
		}
	}()

	for i := 1; i <= 20; i++ {
		writeCounter(t, primary, i)
		tx := transaction(t, primary, uint64(10+i))
		if err := app.Apply(context.Background(), tx); err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if err := app.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatalf("the reader of the replica: %v", err)
	}

	// The reader ends up with the last transaction of the stream.
	n, count, err := readCounter(reader)
	if err != nil {
		t.Fatalf("read the counter: %v", err)
	}
	if n != 20 {
		t.Errorf("the counter is %d, want 20", n)
	}
	if count != 21 {
		t.Errorf("the table holds %d rows, want 21", count)
	}
}

// TestTheFlushMakesTheLogDurableBeforeTheState checks that the state that
// names the sequence number is written after the log is durable.
//
// A flush that cannot make the log durable does not move the applied
// sequence number: the transaction is applied again after a restart.
func TestTheFlushMakesTheLogDurableBeforeTheState(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	if err := app.Apply(context.Background(), tx); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	// The log cannot be synced any more.
	if err := app.file.Close(); err != nil {
		t.Fatalf("close the log: %v", err)
	}
	if err := app.Flush(context.Background()); err == nil {
		t.Fatal("the flush did not report the failure of the sync")
	}

	// The state still holds the sequence number of the baseline.
	st := readState(t, app.statePath)
	if st.Common.AppliedSeq != 10 {
		t.Errorf("the state holds the sequence number %d, want 10", st.Common.AppliedSeq)
	}
}

// TestTheLogIsCheckpointed checks that the log of the replica does not grow
// for ever.
//
// The replica has no writer of its own, SQLite never checkpoints the log on
// its own: the applier does it when the log grew past the threshold.
func TestTheLogIsCheckpointed(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	app.checkpointBytes = testPageSize
	installSnapshot(t, app, primary, "app.db", 3, 10)

	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	if err := app.Apply(context.Background(), tx); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The log was emptied into the database of the replica.
	if size := logSize(t, app.walPath); size > app.checkpointBytes {
		t.Errorf("the log of the replica is %d bytes long, want less than %d", size, app.checkpointBytes)
	}
	checkpoints, busy := app.checkpointStats()
	if checkpoints != 1 {
		t.Errorf("the applier ran %d checkpoints, want 1", checkpoints)
	}
	if busy != 0 {
		t.Errorf("the applier ran %d busy checkpoints, want 0", busy)
	}

	// The state names the generation of the log that the checkpoint left
	// behind.
	st := readState(t, app.statePath)
	hdr, err := wal.ReadHeader(app.walPath)
	if err != nil {
		t.Fatalf("read the header of the log: %v", err)
	}
	if st.WALSalt1 != hdr.Salt1 || st.WALSalt2 != hdr.Salt2 {
		t.Errorf("the state holds the salts %d and %d, the log holds %d and %d", st.WALSalt1, st.WALSalt2, hdr.Salt1, hdr.Salt2)
	}

	// The transaction is in the database of the replica.
	rows := query(t, app.dbPath)
	want := []string{"first", "second"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestACheckpointThatIsHeldByAReaderIsReported checks that a reader that
// holds the replica keeps the log from being emptied and that the applier
// reports that.
func TestACheckpointThatIsHeldByAReaderIsReported(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	app.checkpointBytes = testPageSize
	installSnapshot(t, app, primary, "app.db", 3, 10)

	// The business holds a read transaction on the replica.
	reader, err := sql.Open("sqlite3", "file:"+app.dbPath+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open the replica: %v", err)
	}
	defer func() { _ = reader.Close() }()
	reader.SetMaxOpenConns(1)
	tx, err := reader.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	rows, err := tx.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !rows.Next() {
		t.Fatal("the table holds no row")
	}
	_ = rows.Close()

	write(t, primary, "second")
	seg := transaction(t, primary, 11)
	if err := app.Apply(context.Background(), seg); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The checkpoint was busy: the reader holds the log.
	checkpoints, busy := app.checkpointStats()
	if checkpoints != 1 {
		t.Errorf("the applier ran %d checkpoints, want 1", checkpoints)
	}
	if busy != 1 {
		t.Errorf("the applier ran %d busy checkpoints, want 1", busy)
	}
	// The log grew, the replica is still readable.
	if size := logSize(t, app.walPath); size == 0 {
		t.Error("the log of the replica is empty")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if rows := query(t, app.dbPath); len(rows) != 2 {
		t.Errorf("the table holds %v, want two rows", rows)
	}
}

// TestTheStateHoldsTheSaltOfTheLog checks that the applier continues the
// log of the replica after a restart.
func TestTheStateHoldsTheSaltOfTheLog(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The state names the generation of the log.
	st := readState(t, app.statePath)
	hdr, err := wal.ReadHeader(app.walPath)
	if err != nil {
		t.Fatalf("read the header of the log: %v", err)
	}
	if st.WALSalt1 != hdr.Salt1 || st.WALSalt2 != hdr.Salt2 {
		t.Errorf("the state holds the salts %d and %d, the log holds %d and %d", st.WALSalt1, st.WALSalt2, hdr.Salt1, hdr.Salt2)
	}

	// The replica starts again and continues the log.
	app2 := restartApplier(t, dir, "app.db")
	if app2.salt1 != hdr.Salt1 || app2.salt2 != hdr.Salt2 {
		t.Errorf("the applier holds the salts %d and %d, the log holds %d and %d", app2.salt1, app2.salt2, hdr.Salt1, hdr.Salt2)
	}
	write(t, primary, "third")
	if err := app2.Apply(context.Background(), transaction(t, primary, 12)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app2.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The log holds the transactions of both runs.
	rows := query(t, app.dbPath)
	want := []string{"first", "second", "third"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestTheReplicaCatchesUpAfterACrash checks that a replica that was killed
// in the middle of a transaction catches up after a restart.
//
// The log of the replica holds the frames of the transaction but not its
// commit frame. SQLite ignores a transaction that was not committed and the
// applier applies the transaction again.
func TestTheReplicaCatchesUpAfterACrash(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The process is killed in the middle of the next transaction: the log
	// holds the frames of the transaction but not its commit frame.
	write(t, primary, "third")
	if err := app.Apply(context.Background(), transaction(t, primary, 12)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	frameSize := int64(wal.FrameHeaderSize + testPageSize)
	if err := os.Truncate(app.walPath, logSize(t, app.walPath)-frameSize); err != nil {
		t.Fatalf("truncate the log: %v", err)
	}

	// The replica starts again and applies the transaction again.
	app2 := restartApplier(t, dir, "app.db")
	applied, err := app2.AppliedSeq(context.Background())
	if err != nil {
		t.Fatalf("AppliedSeq: %v", err)
	}
	if applied != 11 {
		t.Errorf("the replica holds the sequence number %d, want 11", applied)
	}
	if err := app2.Apply(context.Background(), transaction(t, primary, 12)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app2.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The replica holds the committed transactions and nothing else.
	rows := query(t, app.dbPath)
	want := []string{"first", "second", "third"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestTheApplierSatisfiesTheContractOfTheProtocol checks that the applier
// is a sink of the protocol.
func TestTheApplierSatisfiesTheContractOfTheProtocol(t *testing.T) {
	var app any = &applier{}
	if _, ok := app.(protocol.SegmentSink); !ok {
		t.Error("the applier is not a segment sink")
	}
	if _, ok := app.(protocol.Flusher); !ok {
		t.Error("the applier is not a flusher")
	}
	if _, ok := app.(protocol.SnapshotSink); !ok {
		t.Error("the applier is not a snapshot sink")
	}
}

// logSize returns the size of the log of the replica.
func logSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

// readHeader returns the header of page 1 of a database file.
func readHeader(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if len(b) < headerSize {
		t.Fatalf("the database is %d bytes long", len(b))
	}
	return b[:headerSize]
}

// TestTheApplierRefusesAReplicaThatWasWritten checks that the applier stops
// when the database of the replica was written by another process.
//
// The applier is the only writer of the replica: the change counter of page
// one of the database file grows with every write transaction.
func TestTheApplierRefusesAReplicaThatWasWritten(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	// Another process wrote the database file of the replica.
	bumpChangeCounter(t, app.dbPath)

	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); !errors.Is(err, ErrForeignWrite) {
		t.Fatalf("the flush reported %v, want ErrForeignWrite", err)
	}
}

// bumpChangeCounter writes the database file of the replica the way another
// process would.
func bumpChangeCounter(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	var head [headerChangeCounter + 4]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		t.Fatalf("read the header of %s: %v", path, err)
	}
	counter := binary.BigEndian.Uint32(head[headerChangeCounter:])
	binary.BigEndian.PutUint32(head[headerChangeCounter:], counter+1)
	if _, err := f.WriteAt(head[:], 0); err != nil {
		t.Fatalf("write the header of %s: %v", path, err)
	}
}

// TestTheApplierRefusesPagesOfAnotherSize checks that the applier refuses a
// transaction whose pages do not fit the replica.
func TestTheApplierRefusesPagesOfAnotherSize(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	tx := transaction(t, primary, 11)
	tx.Pages[0].Data = tx.Pages[0].Data[:testPageSize-1]
	if err := app.Apply(context.Background(), tx); !errors.Is(err, ErrPageSize) {
		t.Fatalf("the applier reported %v, want ErrPageSize", err)
	}
}

// TestOpenRemovesTheLogOfAnInterruptedInstallation checks that the log of
// the generation that was replaced does not survive the installation of a
// new baseline.
//
// The frames of the old generation would be read with the new baseline: the
// two generations would be mixed and the replica would hold the rows of the
// old one.
func TestOpenRemovesTheLogOfAnInterruptedInstallation(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	other := newTestDatabase(t, dir, "other.db", true)
	write(t, other, "other")

	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	// The applier writes a transaction into the log of the replica.
	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// The relay is killed while the new baseline is on its way: the state
	// says that the installation is not finished and the temporary file of
	// the snapshot is on the disk.
	meta := snapshotMeta(t, other, "app.db", 5, 20)
	w, err := app.BeginSnapshot(context.Background(), meta, 1)
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	b, err := os.ReadFile(other)
	if err != nil {
		t.Fatalf("read the database: %v", err)
	}
	if _, err := w.WriteAt(b, 0); err != nil {
		t.Fatalf("write the snapshot: %v", err)
	}
	st := readState(t, app.statePath)
	st.Phase = relay.PhaseInstalling
	if err := relay.WriteState(app.statePath, st); err != nil {
		t.Fatalf("write the state: %v", err)
	}

	// The relay starts again and finishes the installation.
	restartApplier(t, dir, "app.db")

	// The replica holds the rows of the new baseline and not the rows of
	// the generation that was replaced.
	rows := query(t, app.dbPath)
	want := []string{"first", "other"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestTheApplierRefusesALogOfAnotherGeneration checks that the applier stops
// when the log of the replica was written by another process.
func TestTheApplierRefusesALogOfAnotherGeneration(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := app.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Another process wrote the log of the replica.
	foreignLog(t, app.walPath, testPageSize)

	// The relay starts again: the log on the disk is not the log that the
	// state names.
	if _, err := openApplierForTest(dir, "app.db"); !errors.Is(err, ErrForeignLog) {
		t.Fatalf("the restart reported %v, want ErrForeignLog", err)
	}
}

// foreignLog replaces the log of the replica with a log of another
// generation.
func foreignLog(t *testing.T, path string, pageSize uint32) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w, err := wal.NewWriter(f, pageSize)
	if err != nil {
		t.Fatalf("wal.NewWriter: %v", err)
	}
	if err := w.WriteFrame(1, make([]byte, pageSize), 1); err != nil {
		t.Fatalf("wal.WriteFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("wal.Close: %v", err)
	}
}

// TestTheApplierWritesAfterAFailedWrite checks that the applier writes the
// next transaction after the write of a frame failed.
//
// The writer of the log keeps the failure of a write: the applier opens the
// log again so that the next transaction can be written.
func TestTheApplierWritesAfterAFailedWrite(t *testing.T) {
	dir := t.TempDir()
	primary := newTestDatabase(t, dir, "primary.db", true)
	app := newTestApplier(t, dir, "app.db")
	installSnapshot(t, app, primary, "app.db", 3, 10)

	// The log cannot be written any more.
	if err := app.file.Close(); err != nil {
		t.Fatalf("close the log: %v", err)
	}
	write(t, primary, "second")
	if err := app.Apply(context.Background(), transaction(t, primary, 11)); err == nil {
		t.Fatal("the applier did not report the failure of the write")
	}

	// The applier writes the next transaction.
	write(t, primary, "third")
	if err := app.Apply(context.Background(), transaction(t, primary, 12)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
}
