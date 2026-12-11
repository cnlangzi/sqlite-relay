package conn

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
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
	counted, err := c.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	if counted {
		defer c.release()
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
	counted, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	if counted {
		defer c.release()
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
	// The transaction is counted before it starts: a quiesce that drains
	// the gate cannot miss it.
	counted, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := c.conn.Begin()
	if err != nil {
		if counted {
			c.release()
		}
		return nil, err
	}
	c.setInTx()
	return &Tx{tx: tx, conn: c, counted: counted}, nil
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

// acquire blocks until the gate opens and counts the connection as work in
// flight.
//
// It reports whether the connection was counted. The statements of a
// transaction are not counted: the transaction holds the read mark and the
// write lock already.
func (c *Conn) acquire(ctx context.Context) (bool, error) {
	if c.gate == nil || c.inTransaction() {
		return false, nil
	}
	if err := c.gate.Acquire(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// release reports that the connection is done.
func (c *Conn) release() {
	if c.gate != nil {
		c.gate.Release()
	}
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
	counted, err := s.conn.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	if counted {
		defer s.conn.release()
	}
	return s.stmt.Exec(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
}

// Query implements driver.Stmt.
func (s *Stmt) Query(args []driver.Value) (driver.Rows, error) {
	counted, err := s.conn.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	rows, err := s.stmt.Query(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
	if err != nil {
		if counted {
			s.conn.release()
		}
		return nil, err
	}
	if !counted {
		return rows, nil
	}
	return &Rows{Rows: rows, gate: s.conn.gate}, nil
}

// ExecContext implements driver.StmtExecContext.
func (s *Stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	counted, err := s.conn.acquire(ctx)
	if err != nil {
		return nil, err
	}
	if counted {
		defer s.conn.release()
	}
	return s.stmt.Exec(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
}

// QueryContext implements driver.StmtQueryContext.
func (s *Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	counted, err := s.conn.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.stmt.Query(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
	if err != nil {
		if counted {
			s.conn.release()
		}
		return nil, err
	}
	if !counted {
		return rows, nil
	}
	return &Rows{Rows: rows, gate: s.conn.gate}, nil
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
	// counted reports whether the transaction was counted as work in
	// flight.
	counted bool
}

// Commit implements driver.Tx.
func (t *Tx) Commit() error {
	err := t.tx.Commit()
	t.conn.clearInTx()
	if t.counted {
		t.conn.release()
	}
	return err
}

// Rollback implements driver.Tx.
func (t *Tx) Rollback() error {
	err := t.tx.Rollback()
	t.conn.clearInTx()
	if t.counted {
		t.conn.release()
	}
	return err
}

// Rows counts the rows of a query that are in flight.
//
// The wrapper forwards the optional interfaces of the rows of SQLite, so
// that the column metadata of a query survives the gate.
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

// ColumnTypeDatabaseTypeName implements driver.RowsColumnTypeDatabaseTypeName.
func (r *Rows) ColumnTypeDatabaseTypeName(index int) string {
	if t, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return t.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

// ColumnTypeLength implements driver.RowsColumnTypeLength.
func (r *Rows) ColumnTypeLength(index int) (int64, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return t.ColumnTypeLength(index)
	}
	return 0, false
}

// ColumnTypePrecisionScale implements driver.RowsColumnTypePrecisionScale.
func (r *Rows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return t.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

// ColumnTypeNullable implements driver.RowsColumnTypeNullable.
func (r *Rows) ColumnTypeNullable(index int) (bool, bool) {
	if t, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return t.ColumnTypeNullable(index)
	}
	return false, false
}

// ColumnTypeScanType implements driver.RowsColumnTypeScanType.
func (r *Rows) ColumnTypeScanType(index int) reflect.Type {
	if t, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return t.ColumnTypeScanType(index)
	}
	return nil
}

// leave reports that the rows are over.
func (r *Rows) leave() {
	r.once.Do(func() { r.gate.Release() })
}
