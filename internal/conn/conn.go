package conn

import (
	"context"
	"database/sql/driver"
	"fmt"
	"sync"

	"github.com/mattn/go-sqlite3"
)

// Conn is a physical connection to a SQLite database.
//
// It carries the invariants of the database and the gate of the business.
type Conn struct {
	conn     *sqlite3.SQLiteConn
	gate     Gate
	hook     Hook
	registry *Registry

	mu   sync.Mutex
	inTx bool

	// useMu guards the raw use of conn against the close of the
	// connection. The invariants of the connection are checked outside of
	// database/sql, which owns the lifecycle of the connection and closes
	// it when it discards it.
	useMu sync.RWMutex
}

// Prepare implements driver.Conn.
func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	if err := c.wait(context.Background()); err != nil {
		return nil, err
	}
	stmt, err := c.conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &Stmt{stmt: stmt, conn: c}, nil
}

// PrepareContext implements driver.ConnPrepareContext.
//
// The gate is applied when the statement is prepared, so that the context of
// the caller ends the wait for the resume.
func (c *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	stmt, err := c.conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &Stmt{stmt: stmt, conn: c}, nil
}

// Close implements driver.Conn.
func (c *Conn) Close() error {
	c.useMu.Lock()
	defer c.useMu.Unlock()
	if c.registry != nil {
		c.registry.remove(c)
	}
	return c.conn.Close()
}

// Begin implements driver.Conn.
func (c *Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx implements driver.ConnBeginTx.
//
// The context of the caller is passed on, so that a writer that waits for the
// resume can be cancelled.
func (c *Conn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	tx, err := c.conn.Begin()
	if err != nil {
		return nil, err
	}
	c.setInTx()
	if c.gate != nil {
		c.gate.Enter()
	}
	return &Tx{tx: tx, conn: c}, nil
}

// Filename returns the name of the file of the database.
//
// It is empty for a database that lives in memory.
func (c *Conn) Filename() string {
	return c.conn.GetFilename("main")
}

// CheckInvariants verifies the connection level invariants and reinstalls the
// WAL hook if it was replaced.
//
// A connection that was taken over by somebody who set wal_autocheckpoint
// runs the automatic checkpoint of SQLite, which would backfill the WAL
// behind the back of the driver.
func (c *Conn) CheckInvariants() error {
	c.useMu.RLock()
	defer c.useMu.RUnlock()
	n, err := pragmaInt(c.conn, "PRAGMA wal_autocheckpoint")
	if err != nil {
		return fmt.Errorf("conn: read wal_autocheckpoint: %w", err)
	}
	if n == 0 {
		return nil
	}
	// Switching the automatic checkpoint off removes the hook as well, so
	// the hook has to be put back.
	if err := disableAutocheckpoint(c.conn); err != nil {
		return err
	}
	if c.hook != nil {
		c.conn.RegisterWalHook(c.hook)
	}
	return fmt.Errorf("conn: wal_autocheckpoint was set to %d on a managed connection, the WAL hook was replaced", n)
}

// wait blocks until the gate opens.
//
// A statement of a transaction that is already open is let through, otherwise
// the transaction could never finish.
func (c *Conn) wait(ctx context.Context) error {
	if c.gate == nil {
		return nil
	}
	if c.inTransaction() {
		return nil
	}
	return c.gate.Wait(ctx)
}

// track counts the rows of a query that runs outside of a transaction.
//
// The rows hold a read mark on the log until they are closed: a quiesce waits
// for them, and so does the reclaim of the driver.
func (c *Conn) track(rows driver.Rows) driver.Rows {
	if c.gate == nil || c.inTransaction() {
		return rows
	}
	c.gate.Enter()
	return &Rows{Rows: rows, gate: c.gate}
}

// setInTx marks the connection as being inside a transaction.
func (c *Conn) setInTx() {
	c.mu.Lock()
	c.inTx = true
	c.mu.Unlock()
}

func (c *Conn) clearInTx() {
	c.mu.Lock()
	c.inTx = false
	c.mu.Unlock()
}

func (c *Conn) inTransaction() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inTx
}

// Stmt is a prepared statement of a managed connection.
//
// The gate is applied when the statement runs and not when it is prepared:
// the statement pool of database/sql keeps prepared statements around and
// reuses them without preparing them again.
type Stmt struct {
	stmt driver.Stmt
	conn *Conn
}

// Close implements driver.Stmt.
func (s *Stmt) Close() error {
	return s.stmt.Close()
}

// NumInput implements driver.Stmt.
func (s *Stmt) NumInput() int {
	return s.stmt.NumInput()
}

// Exec implements driver.Stmt.
func (s *Stmt) Exec(args []driver.Value) (driver.Result, error) {
	if err := s.conn.wait(context.Background()); err != nil {
		return nil, err
	}
	return s.stmt.Exec(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
}

// Query implements driver.Stmt.
func (s *Stmt) Query(args []driver.Value) (driver.Rows, error) {
	if err := s.conn.wait(context.Background()); err != nil {
		return nil, err
	}
	rows, err := s.stmt.Query(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
	if err != nil {
		return nil, err
	}
	return s.conn.track(rows), nil
}

// ExecContext implements driver.StmtExecContext.
func (s *Stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := s.conn.wait(ctx); err != nil {
		return nil, err
	}
	return s.stmt.Exec(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
}

// QueryContext implements driver.StmtQueryContext.
func (s *Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := s.conn.wait(ctx); err != nil {
		return nil, err
	}
	rows, err := s.stmt.Query(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
	if err != nil {
		return nil, err
	}
	return s.conn.track(rows), nil
}

// namedToValue turns the arguments of a statement into the values the
// driver of SQLite understands.
func namedToValue(args []driver.NamedValue) []driver.Value {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

// Tx is a transaction of a managed connection.
//
// The transaction counts as work in flight: a quiesce waits for it to end.
type Tx struct {
	tx   driver.Tx
	conn *Conn
}

// Commit implements driver.Tx.
func (t *Tx) Commit() error {
	err := t.tx.Commit()
	t.conn.clearInTx()
	if t.conn.gate != nil {
		t.conn.gate.Leave()
	}
	return err
}

// Rollback implements driver.Tx.
func (t *Tx) Rollback() error {
	err := t.tx.Rollback()
	t.conn.clearInTx()
	if t.conn.gate != nil {
		t.conn.gate.Leave()
	}
	return err
}

// Rows counts the rows of a query that are in flight.
type Rows struct {
	driver.Rows
	gate Gate
	once sync.Once
}

// Close implements driver.Rows.
func (r *Rows) Close() error {
	r.leave()
	return r.Rows.Close()
}

// Next implements driver.Rows.
func (r *Rows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err != nil {
		r.leave()
	}
	return err
}

// leave reports that the rows are over.
func (r *Rows) leave() {
	r.once.Do(func() { r.gate.Leave() })
}
