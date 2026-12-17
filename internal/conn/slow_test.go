package conn

import (
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
)

// observer collects the events of the statements of a connection.
type observer struct {
	mu     sync.Mutex
	events []SlowEvent
}

// observe is the observer of the test.
func (o *observer) observe(ev SlowEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, ev)
}

// all returns the events the observer got.
func (o *observer) all() []SlowEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]SlowEvent(nil), o.events...)
}

// reset forgets the events the observer got.
func (o *observer) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

// newObservedDB opens a pool of observed connections on a fresh database.
//
// The events of the setup are forgotten: the test starts with an empty
// observer.
func newObservedDB(t *testing.T, gate Gate, o *observer) *sql.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	var observer SlowObserver
	if o != nil {
		observer = o.observe
	}
	connector, err := New(path+"?_journal_mode=WAL", WithGate(gate), WithSlowObserver(observer))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create the table: %v", err)
	}
	if o != nil {
		o.reset()
	}
	return db
}

// TestTheObserverSeesTheStatements checks that the observer is told of the
// statements of a connection and of the commit of its transaction.
func TestTheObserverSeesTheStatements(t *testing.T) {
	o := &observer{}
	db := newObservedDB(t, NewGate(), o)

	if _, err := db.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	rows, err := db.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("the rows failed: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec("INSERT INTO t(v) VALUES('y')"); err != nil {
		t.Fatalf("the exec of the transaction: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	events := o.all()
	if len(events) != 4 {
		t.Fatalf("the observer got %d events, want 4: %v", len(events), events)
	}
	for i, want := range []struct {
		kind string
		sql  string
	}{
		{KindExec, "INSERT INTO t(v) VALUES('x')"},
		{KindQuery, "SELECT count(*) FROM t"},
		{KindExec, "INSERT INTO t(v) VALUES('y')"},
		{KindCommit, "COMMIT"},
	} {
		if events[i].Kind != want.kind {
			t.Errorf("the event %d is a %q, want %q", i, events[i].Kind, want.kind)
		}
		if events[i].SQL != want.sql {
			t.Errorf("the event %d holds %q, want %q", i, events[i].SQL, want.sql)
		}
		if events[i].Pool != PoolWrite {
			t.Errorf("the event %d is on the pool %q, want %q", i, events[i].Pool, PoolWrite)
		}
		if events[i].Err != nil {
			t.Errorf("the event %d holds the error %v", i, events[i].Err)
		}
	}
}

// TestTheObserverSeesTheFailedStatements checks that the observer is told of
// the statement that failed.
func TestTheObserverSeesTheFailedStatements(t *testing.T) {
	o := &observer{}
	db := newObservedDB(t, NewGate(), o)

	if _, err := db.Exec("INSERT INTO t(id, v) VALUES(1, 'x')"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if _, err := db.Exec("INSERT INTO t(id, v) VALUES(1, 'y')"); err == nil {
		t.Fatal("the second insert did not fail")
	}

	events := o.all()
	if len(events) != 2 {
		t.Fatalf("the observer got %d events, want 2: %v", len(events), events)
	}
	if events[1].Err == nil {
		t.Error("the event of the failed statement holds no error")
	}
}

// TestTheObserverSeesTheReadOnlyConnections checks that the observer is told
// of the pool the statements ran on.
func TestTheObserverSeesTheReadOnlyConnections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	connector, err := New(path + "?_journal_mode=WAL")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	db := sql.OpenDB(connector)
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create the table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close the database: %v", err)
	}

	o := &observer{}
	read, err := New(path, WithReadOnly(), WithSlowObserver(o.observe))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ro := sql.OpenDB(read)
	t.Cleanup(func() { ro.Close() })

	rows, err := ro.Query("SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	events := o.all()
	if len(events) != 1 {
		t.Fatalf("the observer got %d events, want 1: %v", len(events), events)
	}
	if events[0].Pool != PoolRead {
		t.Errorf("the event is on the pool %q, want %q", events[0].Pool, PoolRead)
	}
}

// TestTheObserverSeesNothingWithoutAnObserver checks that a connection that
// nobody watches runs its statements as they were.
//
// The connection reads no clock when nobody watches it.
func TestTheObserverSeesNothingWithoutAnObserver(t *testing.T) {
	db := newObservedDB(t, NewGate(), nil)

	if _, err := db.Exec("INSERT INTO t(v) VALUES('x')"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatalf("the query failed: %v", err)
	}
	if n != 1 {
		t.Errorf("the table holds %d rows, want 1", n)
	}
}
