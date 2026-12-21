package conn

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"time"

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
	// observer watches the statements of the connection. It is nil when
	// nobody watches them.
	observer SlowObserver
	// pool is the pool the connection belongs to.
	pool string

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
	return &Stmt{stmt: stmt, conn: c, query: query}, nil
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
	return &Stmt{stmt: stmt, conn: c, query: query}, nil
}

// QueryContext implements driver.QueryerContext.
//
// The gate is taken once: database/sql does not prepare a statement of its
// own when the connection answers the query itself.
func (c *Conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	counted, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	start := c.start()
	rows, err := c.conn.QueryContext(ctx, query, args)
	if err != nil {
		if counted {
			c.release()
		}
		c.report(start, KindQuery, query, err)
		return nil, err
	}
	return c.rows(rows, counted, start, query), nil
}

// ExecContext implements driver.ExecerContext.
//
// The gate is taken once: database/sql does not prepare a statement of its
// own when the connection answers the statement itself.
func (c *Conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	counted, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	if counted {
		defer c.release()
	}
	start := c.start()
	res, err := c.conn.ExecContext(ctx, query, args)
	c.report(start, KindExec, query, err)
	return res, err
}

// AutoCommit reports whether the connection is outside of a transaction.
func (c *Conn) AutoCommit() bool {
	c.useMu.RLock()
	defer c.useMu.RUnlock()
	return c.conn.AutoCommit()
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

// start returns the time a statement began.
//
// It is the zero time when nobody watches the statements of the connection:
// the connection reads no clock for a statement that nobody asked about.
//
// The clock is read after the gate, so that the wait of the gate is not
// part of the time of the statement.
func (c *Conn) start() time.Time {
	if c.observer == nil {
		return time.Time{}
	}
	return time.Now()
}

// report tells the observer that a statement ended.
func (c *Conn) report(start time.Time, kind, query string, err error) {
	if c.observer == nil {
		return
	}
	c.observer(SlowEvent{
		Pool:     c.pool,
		Kind:     kind,
		SQL:      query,
		Duration: time.Since(start),
		Err:      err,
	})
}

// rows wraps the rows of a query.
//
// The wrapper counts the rows in the gate when the query was counted and it
// reports the query to the observer of the connection. A query that nobody
// watches and that holds no count of the gate keeps the rows of SQLite.
func (c *Conn) rows(rows driver.Rows, counted bool, start time.Time, query string) driver.Rows {
	if !counted && c.observer == nil {
		return rows
	}
	r := &Rows{Rows: rows, conn: c, start: start, query: query}
	if counted {
		r.gate = c.gate
	}
	return r
}

// Stmt is a prepared statement of a managed connection.
//
// The gate is applied when the statement runs and not when it is prepared:
// the statement pool of database/sql keeps prepared statements around and
// reuses them without preparing them again.
type Stmt struct {
	stmt driver.Stmt
	conn *Conn
	// query is the text of the statement.
	query string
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
	start := s.conn.start()
	res, err := s.stmt.Exec(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
	s.conn.report(start, KindExec, s.query, err)
	return res, err
}

// Query implements driver.Stmt.
func (s *Stmt) Query(args []driver.Value) (driver.Rows, error) {
	counted, err := s.conn.acquire(context.Background())
	if err != nil {
		return nil, err
	}
	start := s.conn.start()
	rows, err := s.stmt.Query(args) //nolint:staticcheck // a driver has to implement the deprecated methods of driver.Stmt
	if err != nil {
		if counted {
			s.conn.release()
		}
		s.conn.report(start, KindQuery, s.query, err)
		return nil, err
	}
	return s.conn.rows(rows, counted, start, s.query), nil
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
	start := s.conn.start()
	res, err := s.stmt.Exec(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
	s.conn.report(start, KindExec, s.query, err)
	return res, err
}

// QueryContext implements driver.StmtQueryContext.
func (s *Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	counted, err := s.conn.acquire(ctx)
	if err != nil {
		return nil, err
	}
	start := s.conn.start()
	rows, err := s.stmt.Query(namedToValue(args)) //nolint:staticcheck // the statement is held as a driver.Stmt, whose methods are deprecated
	if err != nil {
		if counted {
			s.conn.release()
		}
		s.conn.report(start, KindQuery, s.query, err)
		return nil, err
	}
	return s.conn.rows(rows, counted, start, s.query), nil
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
	start := t.conn.start()
	err := t.tx.Commit()
	t.conn.clearInTx()
	if t.counted {
		t.conn.release()
	}
	t.conn.report(start, KindCommit, "COMMIT", err)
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
	conn *Conn
	// gate is the gate of the connection. It is nil when the rows hold no
	// count of it.
	gate Gate
	// start is the time the query began. It is the zero time when nobody
	// watches the statements of the connection.
	start time.Time
	// query is the text of the statement.
	query string
	// releaseOnce gives the count of the gate back once.
	releaseOnce sync.Once
	// reportOnce tells the observer that the query ended once.
	reportOnce sync.Once
}

// Close implements driver.Rows.
func (r *Rows) Close() error {
	r.release()
	err := r.Rows.Close()
	r.report(err)
	return err
}

// Next implements driver.Rows.
func (r *Rows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err != nil {
		r.release()
		r.report(err)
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

// release gives the count of the gate back.
//
// The count goes back before the rows of SQLite are closed, so that a
// quiesce does not wait for the close.
func (r *Rows) release() {
	r.releaseOnce.Do(func() {
		if r.gate != nil {
			r.gate.Release()
		}
	})
}

// report tells the observer of the connection that the query ended.
//
// It happens once: the end of the rows is the first error of the rows or
// the close of them.
func (r *Rows) report(err error) {
	r.reportOnce.Do(func() {
		if err != nil && !errors.Is(err, io.EOF) {
			r.conn.report(r.start, KindQuery, r.query, err)
			return
		}
		r.conn.report(r.start, KindQuery, r.query, nil)
	})
}
