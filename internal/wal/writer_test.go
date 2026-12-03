package wal

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

// pageImage returns a page image that is filled with the given byte.
func pageImage(fill byte) []byte {
	return bytes.Repeat([]byte{fill}, testPageSize)
}

// wantFrame is a frame the writer wrote.
type wantFrame struct {
	pgno uint32
	fill byte
}

// TestWriterFramesAreReadBack checks that the reader finds the transactions
// the writer wrote.
func TestWriterFramesAreReadBack(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db-wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()

	w, err := NewWriter(f, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	// The first transaction holds two frames, the second one a single frame.
	if err := w.WriteFrame(1, pageImage('a'), 0); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.WriteFrame(2, pageImage('b'), 3); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.WriteFrame(3, pageImage('c'), 4); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	scan, err := openReader(t, path).Scan()
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if scan.Truncated {
		t.Fatal("the scan stopped on a frame that fails validation")
	}
	if len(scan.Transactions) != 2 {
		t.Fatalf("got %d transactions, want 2", len(scan.Transactions))
	}
	if scan.Transactions[0].CommitFrame != 2 {
		t.Errorf("the first transaction ends at frame %d, want 2", scan.Transactions[0].CommitFrame)
	}
	if scan.Transactions[0].CommitPages != 3 {
		t.Errorf("the first transaction leaves %d pages, want 3", scan.Transactions[0].CommitPages)
	}
	if scan.Transactions[1].CommitFrame != 3 {
		t.Errorf("the second transaction ends at frame %d, want 3", scan.Transactions[1].CommitFrame)
	}
	if scan.Transactions[1].CommitPages != 4 {
		t.Errorf("the second transaction leaves %d pages, want 4", scan.Transactions[1].CommitPages)
	}
	// The frames of a transaction keep their order and only the last one
	// ends it.
	want := [][]wantFrame{
		{{1, 'a'}, {2, 'b'}},
		{{3, 'c'}},
	}
	for i, tx := range scan.Transactions {
		for j, frame := range tx.Frames {
			if frame.Pgno != want[i][j].pgno {
				t.Errorf("the frame %d of the transaction %d holds page %d, want %d", j, i, frame.Pgno, want[i][j].pgno)
			}
			if j < len(tx.Frames)-1 && frame.CommitPages != 0 {
				t.Errorf("the frame %d of the transaction %d ends a transaction", j, i)
			}
			if !bytes.Equal(frame.Data, pageImage(want[i][j].fill)) {
				t.Errorf("the frame %d of the transaction %d holds another page image", j, i)
			}
		}
	}
}

// TestWriterWALIsAcceptedBySQLite checks that SQLite reads the transaction
// the writer wrote.
func TestWriterWALIsAcceptedBySQLite(t *testing.T) {
	fixture := newSQLiteFixture(t, 1)
	writeSegment(t, fixture, fixture.transactions)

	rows := readRows(t, fixture.dbPath)
	want := []string{"first", "row-0"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestWriterContinuesAnExistingWAL checks that a WAL that is written in two
// parts holds both of them.
func TestWriterContinuesAnExistingWAL(t *testing.T) {
	fixture := newSQLiteFixture(t, 2)
	writeSegment(t, fixture, fixture.transactions[:1])
	writeSegment(t, fixture, fixture.transactions[1:])

	scan, err := openReader(t, fixture.dbPath+"-wal").Scan()
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if scan.Truncated {
		t.Fatal("the scan stopped on a frame that fails validation")
	}
	if len(scan.Transactions) != 2 {
		t.Fatalf("got %d transactions, want 2", len(scan.Transactions))
	}
	// The reader finds the transaction boundaries the writer wrote.
	for i, tx := range scan.Transactions {
		frames := fixture.transactions[i]
		if len(tx.Frames) != len(frames) {
			t.Errorf("the transaction %d holds %d frames, want %d", i, len(tx.Frames), len(frames))
			continue
		}
		last := frames[len(frames)-1]
		if tx.CommitPages != last.commitPages {
			t.Errorf("the transaction %d leaves %d pages, want %d", i, tx.CommitPages, last.commitPages)
		}
	}
	// SQLite reads both parts of the log.
	rows := readRows(t, fixture.dbPath)
	want := []string{"first", "row-0", "row-1"}
	if len(rows) != len(want) {
		t.Fatalf("the table holds %v, want %v", rows, want)
	}
	for i := range want {
		if rows[i] != want[i] {
			t.Errorf("the row %d is %q, want %q", i, rows[i], want[i])
		}
	}
}

// TestWriterRejectsAPageImageOfTheWrongSize checks that a frame with a page
// image of the wrong length is not written.
func TestWriterRejectsAPageImageOfTheWrongSize(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db-wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()

	w, err := NewWriter(f, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	before, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	err = w.WriteFrame(1, pageImage('a')[:testPageSize-1], 0)
	if !errors.Is(err, ErrPageImageSize) {
		t.Fatalf("err = %v, want ErrPageImageSize", err)
	}
	after, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if after.Size() != before.Size() {
		t.Errorf("the log grew by %d bytes, want 0", after.Size()-before.Size())
	}

	// The writer is still usable, the frame that follows lands where it
	// belongs.
	if err := w.WriteFrame(1, pageImage('a'), 2); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	scan, err := openReader(t, path).Scan()
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(scan.Transactions) != 1 {
		t.Fatalf("got %d transactions, want 1", len(scan.Transactions))
	}
}

// TestWriterStopsAfterAFailedWrite checks that a writer whose write failed
// does not write the frames that would sit behind the frame that failed.
func TestWriterStopsAfterAFailedWrite(t *testing.T) {
	bw := &brokenWriter{}
	w, err := NewWriter(bw, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.WriteFrame(1, pageImage('a'), 0); err == nil {
		t.Fatal("WriteFrame did not report the failure of the write")
	}
	written := bw.written
	err = w.WriteFrame(2, pageImage('b'), 2)
	if err == nil {
		t.Fatal("the writer wrote a frame after a failed write")
	}
	if bw.written != written {
		t.Errorf("the writer wrote %d bytes after a failed write, want 0", bw.written-written)
	}
	if err := w.Close(); err == nil {
		t.Fatal("Close did not report the failure of the write")
	}
}

// TestOpenWriterReportsAFailedRead checks that a WAL that cannot be read is
// not continued: the frames that follow the failure are not lost.
func TestOpenWriterReportsAFailedRead(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.WriteFrame(1, pageImage('a'), 2); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	reader := &brokenReader{wal: buf.Bytes()}
	_, err = OpenWriter(reader, &buf, int64(buf.Len()), testPageSize)
	if err == nil {
		t.Fatal("OpenWriter continued a WAL that cannot be read")
	}
}

// brokenWriter lets the header through and fails the first frame.
type brokenWriter struct {
	writes  int
	written int
}

func (w *brokenWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == 2 {
		w.written += 10
		return 10, errors.New("the disk is full")
	}
	w.written += len(p)
	return len(p), nil
}

// brokenReader reads the header of a WAL and fails on the frames.
type brokenReader struct {
	wal []byte
}

func (r *brokenReader) ReadAt(p []byte, off int64) (int, error) {
	if off == 0 {
		return copy(p, r.wal), nil
	}
	return 0, errors.New("the disk is gone")
}

// TestWriterRejectsAnInvalidPageSize checks that no header is written for a
// page size SQLite does not accept.
func TestWriterRejectsAnInvalidPageSize(t *testing.T) {
	for _, pageSize := range []uint32{0, 256, 1000, 2 * MaxPageSize} {
		var buf bytes.Buffer
		_, err := NewWriter(&buf, pageSize)
		if !errors.Is(err, ErrInvalidPageSize) {
			t.Errorf("the page size %d: err = %v, want ErrInvalidPageSize", pageSize, err)
		}
		if buf.Len() != 0 {
			t.Errorf("the page size %d: the writer wrote %d bytes, want 0", pageSize, buf.Len())
		}
	}
}

// TestOpenWriterRejectsAnotherPageSize checks that a WAL is not continued
// with a page size that is not its own.
func TestOpenWriterRejectsAnotherPageSize(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db-wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()

	w, err := NewWriter(f, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	_, err = OpenWriter(f, f, info.Size(), 2*testPageSize)
	if !errors.Is(err, ErrInvalidPageSize) {
		t.Fatalf("err = %v, want ErrInvalidPageSize", err)
	}
}

// TestOpenWriterContinuesAfterATornFrame checks that a frame that was cut
// short does not stop the writer: the frames that follow it overwrite it.
func TestOpenWriterContinuesAfterATornFrame(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db-wal")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()

	w, err := NewWriter(f, testPageSize)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.WriteFrame(1, pageImage('a'), 0); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.WriteFrame(2, pageImage('b'), 3); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Cut the second frame short, the way a process that was killed leaves
	// the log.
	frameSize := int64(FrameHeaderSize + testPageSize)
	if err := f.Truncate(int64(HeaderSize) + frameSize + 16); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}

	w, err = OpenWriter(f, f, info.Size(), testPageSize)
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	if err := w.WriteFrame(3, pageImage('c'), 4); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reader := openReader(t, path)
	scan, err := reader.Scan()
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if scan.Truncated {
		t.Fatal("the scan stopped on a frame that fails validation")
	}
	// The frame that was cut short is gone, the frame that follows the
	// last complete one ends the transaction.
	if len(scan.Transactions) != 1 {
		t.Fatalf("got %d transactions, want 1", len(scan.Transactions))
	}
	tx := scan.Transactions[0]
	if len(tx.Frames) != 2 {
		t.Fatalf("got %d frames, want 2", len(tx.Frames))
	}
	if tx.Frames[0].Pgno != 1 || tx.Frames[1].Pgno != 3 {
		t.Errorf("the transaction holds the pages %d and %d, want 1 and 3", tx.Frames[0].Pgno, tx.Frames[1].Pgno)
	}
	if tx.CommitPages != 4 {
		t.Errorf("the transaction leaves %d pages, want 4", tx.CommitPages)
	}
	// The writer and the reader agree on the chain of the log.
	if reader.seed != w.Checksum() {
		t.Errorf("the chain of the writer is %+v, want %+v", w.Checksum(), reader.seed)
	}
}

// TestOpenWriterRejectsABrokenWAL checks that a file that is not a WAL is not
// continued.
func TestOpenWriterRejectsABrokenWAL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db-wal")
	if err := os.WriteFile(path, make([]byte, HeaderSize), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()

	_, err = OpenWriter(f, f, HeaderSize, testPageSize)
	if !errors.Is(err, ErrInvalidHeader) {
		t.Fatalf("err = %v, want ErrInvalidHeader", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != HeaderSize {
		t.Errorf("the log grew to %d bytes, want %d", info.Size(), HeaderSize)
	}

	// A file that is too short to hold a header is no WAL at all.
	shortPath := filepath.Join(dir, "short.db-wal")
	if err := os.WriteFile(shortPath, make([]byte, HeaderSize-1), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	short, err := os.OpenFile(shortPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = short.Close() }()
	_, err = OpenWriter(short, short, HeaderSize-1, testPageSize)
	if !errors.Is(err, ErrNoWAL) {
		t.Fatalf("err = %v, want ErrNoWAL", err)
	}
}

// pageFrame is one page image of a transaction.
type pageFrame struct {
	pgno        uint32
	data        []byte
	commitPages uint32
}

// sqliteFixture is a database file and the transactions that SQLite wrote
// into its write-ahead log.
type sqliteFixture struct {
	// dbPath is the path of the database file.
	dbPath string
	// pageSize is the page size of the database.
	pageSize uint32
	// transactions holds the page images of the transactions, in the order
	// SQLite wrote them.
	transactions [][]pageFrame
}

// newSQLiteFixture creates a database with a table and returns it together
// with the transactions SQLite wrote into its write-ahead log.
//
// The database file holds the first row only, the transactions hold the rows
// that came after it: a reader that sees the rows of the transactions read
// the log.
func newSQLiteFixture(t *testing.T, rows int) sqliteFixture {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "relay.db")

	db, err := sql.Open("sqlite3", dbPath+"?_journal_mode=WAL")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// The pool holds one connection: the pragma of the DSN and the writes
	// that follow it have to run on the same connection.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec("INSERT INTO t(v) VALUES('first')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	// Move the first row into the database file, the log holds the rows
	// that come after it only.
	if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	basePath := filepath.Join(dir, "base.db")
	copyFile(t, dbPath, basePath)

	for i := range rows {
		if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", fmt.Sprintf("row-%d", i)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	// Copy the log of SQLite before the connection closes: closing it
	// checkpoints the log into the database file.
	walPath := filepath.Join(dir, "sqlite.wal")
	copyFile(t, dbPath+"-wal", walPath)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Put the database file back to the state it had before the rows of
	// the log were written.
	copyFile(t, basePath, dbPath)

	reader, err := Open(walPath)
	if err != nil {
		t.Fatalf("open the log of SQLite: %v", err)
	}
	defer func() { _ = reader.Close() }()
	scan, err := reader.Scan()
	if err != nil {
		t.Fatalf("scan the log of SQLite: %v", err)
	}
	if scan.Truncated {
		t.Fatal("the log of SQLite is truncated")
	}
	fixture := sqliteFixture{dbPath: dbPath, pageSize: scan.Header.PageSize}
	for _, tx := range scan.Transactions {
		frames := make([]pageFrame, 0, len(tx.Frames))
		for _, frame := range tx.Frames {
			frames = append(frames, pageFrame{pgno: frame.Pgno, data: frame.Data, commitPages: frame.CommitPages})
		}
		fixture.transactions = append(fixture.transactions, frames)
	}
	if len(fixture.transactions) != rows {
		t.Fatalf("the log of SQLite holds %d transactions, want %d", len(fixture.transactions), rows)
	}
	return fixture
}

// writeSegment writes the transactions into the write-ahead log of the
// database. It continues the log when it already exists.
func writeSegment(t *testing.T, fixture sqliteFixture, transactions [][]pageFrame) {
	t.Helper()
	path := fixture.dbPath + "-wal"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the log: %v", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat the log: %v", err)
	}
	var w *Writer
	if info.Size() == 0 {
		w, err = NewWriter(f, fixture.pageSize)
	} else {
		w, err = OpenWriter(f, f, info.Size(), fixture.pageSize)
	}
	if err != nil {
		t.Fatalf("open the writer: %v", err)
	}
	for _, tx := range transactions {
		for _, frame := range tx {
			if err := w.WriteFrame(frame.pgno, frame.data, frame.commitPages); err != nil {
				t.Fatalf("write the frame of page %d: %v", frame.pgno, err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close the writer: %v", err)
	}
}

// readRows reads the values of the table of the database.
func readRows(t *testing.T, dbPath string) []string {
	t.Helper()
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatalf("scan: %v", err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return values
}

// copyFile copies a file.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}
