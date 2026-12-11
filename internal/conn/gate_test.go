package conn

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

// newTestDB opens a pool of gated connections on a fresh database.
func newTestDB(t *testing.T, gate Gate) *sql.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	connector, err := New(path+"?_journal_mode=WAL", WithGate(gate))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create the table: %v", err)
	}
	return db
}

// TestTheGateHoldsTheStatementsBack checks that a statement that runs
// outside of a transaction waits for the resume.
func TestTheGateHoldsTheStatementsBack(t *testing.T) {
	gate := NewGate()
	db := newTestDB(t, gate)

	if err := gate.Quiesce(context.Background()); err != nil {
		t.Fatalf("Quiesce: %v", err)
	}
	defer gate.Resume()

	done := make(chan error, 1)
	go func() {
		_, err := db.Exec("INSERT INTO t(v) VALUES('blocked')")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the statement was not held back: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	gate.Resume()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the statement failed after the resume: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the statement did not continue after the resume")
	}
}

// TestTheGateLetsTheTransactionThrough checks that the statements of a
// transaction that is open already are not held back.
//
// The transaction could never finish otherwise.
func TestTheGateLetsTheTransactionThrough(t *testing.T) {
	gate := NewGate()
	db := newTestDB(t, gate)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	// The quiesce waits for the transaction, the statement of the
	// transaction is let through.
	quiesced := make(chan error, 1)
	go func() {
		quiesced <- gate.Quiesce(context.Background())
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !gate.Quiesced() {
		if time.Now().After(deadline) {
			t.Fatal("the gate is not closed")
		}
		time.Sleep(time.Millisecond)
	}

	done := make(chan error, 1)
	go func() {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('inside')")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the statement of the transaction was held back: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the statement of the transaction did not run")
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatalf("the quiesce failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the quiesce did not return after the transaction ended")
	}
}

// TestTheGateWaitsForTheRows checks that a quiesce waits for the rows that
// are in flight.
//
// The rows hold a read mark on the log: a checkpoint cannot write the log
// back while they are there.
func TestTheGateWaitsForTheRows(t *testing.T) {
	gate := NewGate()
	db := newTestDB(t, gate)

	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}

	quiesced := make(chan error, 1)
	go func() {
		quiesced <- gate.Quiesce(context.Background())
	}()
	select {
	case err := <-quiesced:
		t.Fatalf("the quiesce did not wait for the rows: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatalf("the quiesce failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the quiesce did not return after the rows were closed")
	}
}

// TestTheGateCountsTheRowsOfATransaction checks that the rows of a
// transaction are not counted as work in flight.
//
// The transaction itself is the work in flight: it holds the read mark.
func TestTheGateCountsTheRowsOfATransaction(t *testing.T) {
	gate := NewGate()
	db := newTestDB(t, gate)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	rows, err := tx.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	// The transaction is in flight, the quiesce waits for it.
	quiesced := make(chan error, 1)
	go func() {
		quiesced <- gate.Quiesce(context.Background())
	}()
	select {
	case err := <-quiesced:
		t.Fatalf("the quiesce did not wait for the transaction: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatalf("the quiesce failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the quiesce did not return after the transaction ended")
	}
}

// TestTheRowsKeepTheirColumnTypes checks that the gate does not take the
// column metadata of a query away.
//
// The rows of the driver of SQLite name the type of their columns: a query
// that does not know them cannot scan its values.
func TestTheRowsKeepTheirColumnTypes(t *testing.T) {
	gate := NewGate()
	db := newTestDB(t, gate)

	rows, err := db.Query("SELECT id, v FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		t.Fatalf("column types: %v", err)
	}
	if len(types) != 2 {
		t.Fatalf("the query holds %d columns, want 2", len(types))
	}
	if got := types[0].DatabaseTypeName(); got != "INTEGER" {
		t.Errorf("the first column is a %q, want INTEGER", got)
	}
}
