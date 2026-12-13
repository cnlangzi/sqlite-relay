package conn

import (
	"context"
	"database/sql/driver"
	"fmt"
	"time"

	"github.com/mattn/go-sqlite3"
)

// Hook is the callback SQLite runs after a transaction committed.
type Hook func(dbName string, frames int) int

// defaultBusyTimeout is the busy timeout of a connection that does not get
// one.
const defaultBusyTimeout = 5 * time.Second

// Connector opens the connections of a pool.
//
// Every physical connection of the pool passes through Connect, so the
// invariants are installed on all of them, not only on the first one.
type Connector struct {
	dsn         string
	busyTimeout time.Duration
	hook        Hook
	gate        Gate
	registry    *Registry
	readOnly    bool
	observer    SlowObserver
	drv         *sqlite3.SQLiteDriver
}

// Option sets a value of the configuration of a connector.
type Option func(*Connector)

// WithGate sets the gate of the connections.
//
// The connections wait for the gate before they run a statement outside of a
// transaction.
func WithGate(g Gate) Option {
	return func(c *Connector) {
		c.gate = g
	}
}

// WithHook sets the WAL callback of the connections.
//
// The callback announces the commits of the connections to the driver. A
// connection without a callback announces nothing.
func WithHook(h Hook) Option {
	return func(c *Connector) {
		c.hook = h
	}
}

// WithBusyTimeout sets the busy timeout of the connections.
func WithBusyTimeout(d time.Duration) Option {
	return func(c *Connector) {
		c.busyTimeout = d
	}
}

// WithRegistry sets the registry the connections are recorded in.
//
// The registry lets the driver patrol the invariants of the connections.
func WithRegistry(r *Registry) Option {
	return func(c *Connector) {
		c.registry = r
	}
}

// WithReadOnly opens the connections read only.
//
// The DSN is turned into one that opens the database read only, whatever it
// says. A read only connection writes nothing: it carries no WAL hook, it
// holds no invariant of the journal mode and it is not recorded in a
// registry.
func WithReadOnly() Option {
	return func(c *Connector) {
		c.readOnly = true
	}
}

// WithSlowObserver sets the observer of the statements of the connections.
//
// The observer is called when a statement of a connection ends. The
// connection reads no clock when no observer is set.
func WithSlowObserver(o SlowObserver) Option {
	return func(c *Connector) {
		c.observer = o
	}
}

// New returns the connector of the connections of a pool.
//
// The connector opens no connection of its own: the caller opens the pool it
// belongs to.
//
// The call fails when the DSN of a read only connector cannot be parsed.
func New(dsn string, opts ...Option) (*Connector, error) {
	c := &Connector{dsn: dsn}
	for _, opt := range opts {
		opt(c)
	}
	if c.busyTimeout <= 0 {
		c.busyTimeout = defaultBusyTimeout
	}
	if c.readOnly {
		readOnly, err := ReadOnlyDSN(c.dsn)
		if err != nil {
			return nil, err
		}
		c.dsn = readOnly
	}
	c.drv = &sqlite3.SQLiteDriver{ConnectHook: c.connectHook}
	return c, nil
}

// Connect opens a new physical connection and installs the invariants on it.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	sc, ok := conn.(*sqlite3.SQLiteConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("conn: unexpected connection type %T", conn)
	}
	mc := &Conn{conn: sc, gate: c.gate, hook: c.hook, registry: c.registry, observer: c.observer, pool: c.pool()}
	if c.registry != nil && !c.readOnly {
		// A read only connection holds no hook that could get lost: it is
		// not patrolled.
		c.registry.add(mc)
	}
	return mc, nil
}

// pool is the name of the pool the connections of the connector belong to.
func (c *Connector) pool() string {
	if c.readOnly {
		return poolRead
	}
	return poolWrite
}

// Driver implements driver.Connector.
func (c *Connector) Driver() driver.Driver {
	return c.drv
}

// connectHook installs the invariants of the connection.
//
// The order matters: SQLite replaces a registered WAL hook whenever
// wal_autocheckpoint is set, so the autocheckpoint has to be disabled before
// the hook is installed.
func (c *Connector) connectHook(conn *sqlite3.SQLiteConn) error {
	if _, err := conn.Exec(fmt.Sprintf("PRAGMA busy_timeout = %d", c.busyTimeout.Milliseconds()), nil); err != nil {
		return fmt.Errorf("conn: set busy_timeout: %w", err)
	}
	if c.readOnly {
		return nil
	}
	mode, err := pragmaString(conn, "PRAGMA journal_mode")
	if err != nil {
		return fmt.Errorf("conn: read journal_mode: %w", err)
	}
	if mode != "wal" {
		if _, err := conn.Exec("PRAGMA journal_mode = WAL", nil); err != nil {
			return fmt.Errorf("conn: set journal_mode: %w", err)
		}
		if mode, err = pragmaString(conn, "PRAGMA journal_mode"); err != nil {
			return fmt.Errorf("conn: read journal_mode: %w", err)
		}
	}
	if mode != "wal" {
		return fmt.Errorf("conn: journal_mode is %q, want \"wal\"", mode)
	}
	if err := disableAutocheckpoint(conn); err != nil {
		return err
	}
	if c.hook != nil {
		conn.RegisterWalHook(c.hook)
	}
	return nil
}

// disableAutocheckpoint turns the automatic checkpoint off and verifies that
// the WAL hook is still the one the connector installed.
//
// SQLite answers PRAGMA wal_autocheckpoint with the threshold of the
// automatic checkpoint hook. As long as the connector owns the hook the answer
// is zero.
func disableAutocheckpoint(conn *sqlite3.SQLiteConn) error {
	if _, err := conn.Exec("PRAGMA wal_autocheckpoint = 0", nil); err != nil {
		return fmt.Errorf("conn: set wal_autocheckpoint: %w", err)
	}
	n, err := pragmaInt(conn, "PRAGMA wal_autocheckpoint")
	if err != nil {
		return fmt.Errorf("conn: read wal_autocheckpoint: %w", err)
	}
	if n != 0 {
		return fmt.Errorf("conn: wal_autocheckpoint is %d, want 0", n)
	}
	return nil
}
