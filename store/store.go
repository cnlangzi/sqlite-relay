// Package store is the way of the business into the primary database.
//
// The store owns the connections of the primary database: a write pool that
// the batch writer uses and a read pool of read only connections. Both pools
// share a gate: a quiesce holds the statements that run outside of a
// transaction back and waits for the transactions and the rows that are in
// flight to drain.
//
// The store hands out no pool of its own. The business writes through the
// batch writer and reads through the read pool, so that no write bypasses the
// writer and no read writes to the database.
//
// The driver captures the changes of the primary database. The store opens it
// and hands it out: the consumer of the relay takes the driver, the business
// takes the store.
package store

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// The defaults of the configuration.
const (
	// defaultMaxOpenConns is the size of the write pool. SQLite has one
	// writer, so a single connection is enough.
	defaultMaxOpenConns = 1
)

// config holds the values of the options of a store.
type config struct {
	// dsn is the DSN of the write pool and of the driver.
	dsn string
	// readDSN is the DSN of the read pool.
	readDSN string
	// maxOpenConns bounds the size of the write pool.
	maxOpenConns int
	// maxOpenReadConns bounds the size of the read pool. It is -1 when the
	// caller did not set it.
	maxOpenReadConns int
	// busyTimeout is the busy timeout of every connection.
	busyTimeout time.Duration
	// slowLog reports whether the log of the slow statements is on.
	slowLog bool
	// slowThreshold is the time a statement has to take to be logged.
	slowThreshold time.Duration
	// slowWriter is where the lines of the log go.
	slowWriter io.Writer
	// batch are the options of the batch writer.
	batch []batch.Option
	// driver are the options of the driver.
	driver []driver.Option
}

// Option sets a value of the configuration of a store.
type Option func(*config)

// WithDSN sets the DSN of the primary database.
//
// The write pool and the driver use it. It is a mattn DSN that points at a
// file on disk: a database that lives in memory has no WAL and cannot be
// captured.
func WithDSN(dsn string) Option {
	return func(c *config) {
		c.dsn = dsn
	}
}

// WithReadDSN sets the DSN of the read pool.
//
// The read pool opens the database read only, whatever the DSN says. The
// DSN is required: a store without a read pool would read through the write
// pool, and the writes of the business would fight the reads for the lock of
// SQLite.
func WithReadDSN(dsn string) Option {
	return func(c *config) {
		c.readDSN = dsn
	}
}

// WithMaxOpenConns sets the size of the write pool.
//
// A value that is not greater than zero is a value that was not set. The
// default is a single connection: SQLite has one writer, and a second
// connection of the write pool would only wait for the write lock.
func WithMaxOpenConns(n int) Option {
	return func(c *config) {
		c.maxOpenConns = n
	}
}

// WithMaxOpenReadConns sets the size of the read pool.
//
// Zero lets the pool open as many connections as it needs. The default is
// max(10, 2*runtime.NumCPU()).
func WithMaxOpenReadConns(n int) Option {
	return func(c *config) {
		c.maxOpenReadConns = n
	}
}

// WithBusyTimeout sets the busy timeout of every connection.
//
// The driver and both pools use it. A value that is not greater than zero is
// the default of the driver: five seconds.
func WithBusyTimeout(d time.Duration) Option {
	return func(c *config) {
		c.busyTimeout = d
	}
}

// WithSlowLog logs the statements of the business that take longer than the
// threshold.
//
// The lines go into the writer the caller gives. A writer that is nil writes
// to the standard error. A threshold that is not greater than zero is a
// hundred milliseconds.
//
// The business is never held back by the log: the statements that the log
// cannot take are dropped, and the count of the dropped ones shows up in the
// log itself.
//
// The close of the store waits for the lines that are in the queue: a writer
// that blocks holds the close back. The log writes in a goroutine of its
// own, so a writer that panics takes the process down.
//
// The log is off when the option is not given.
func WithSlowLog(threshold time.Duration, w io.Writer) Option {
	return func(c *config) {
		c.slowLog = true
		c.slowThreshold = threshold
		c.slowWriter = w
	}
}

// WithBatch sets the options of the batch writer.
//
// The options are the ones of the batch package.
//
// The store watches the latencies of the writes itself: the statistics of
// the store hold them. An observer of the latencies that the caller sets is
// called as well.
func WithBatch(opts ...batch.Option) Option {
	return func(c *config) {
		c.batch = append(c.batch, opts...)
	}
}

// WithScanInterval sets the interval of the periodic scan of the driver.
func WithScanInterval(d time.Duration) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithScanInterval(d))
	}
}

// WithReclaimBytes sets the size of the WAL above which the driver tries to
// give the WAL space back to SQLite.
func WithReclaimBytes(n int64) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithReclaimBytes(n))
	}
}

// WithWALMaxBytes sets the size of the write-ahead log above which the
// driver gives the WAL space back to SQLite.
//
// The driver waits for the capture position to be acknowledged while a
// consumer holds the frames of the log.
func WithWALMaxBytes(n int64) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithWALMaxBytes(n))
	}
}

// WithReclaimInterval sets the shortest interval between two reclaim
// attempts.
func WithReclaimInterval(d time.Duration) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithReclaimInterval(d))
	}
}

// WithReclaimTimeout bounds how long a reclaim waits for the capture
// position to be acknowledged.
func WithReclaimTimeout(d time.Duration) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithReclaimTimeout(d))
	}
}

// WithSnapshotRetries sets the number of times a snapshot is retried before
// it gives up.
func WithSnapshotRetries(n int) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithSnapshotRetries(n))
	}
}

// WithTruncateOnReclaim lets the reclaim shrink the WAL file.
func WithTruncateOnReclaim(b bool) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithTruncateOnReclaim(b))
	}
}

// WithEventBuffer sets the size of the notification channel of the driver.
func WithEventBuffer(n int) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithEventBuffer(n))
	}
}

// WithResumePosition sets the capture position the driver continues from. It
// is the position a snapshot returned.
func WithResumePosition(pos driver.Position) Option {
	return func(c *config) {
		c.driver = append(c.driver, driver.WithResumePosition(pos))
	}
}

// withDefaults fills the values the caller left empty.
func (c config) withDefaults() config {
	if c.maxOpenConns <= 0 {
		c.maxOpenConns = defaultMaxOpenConns
	}
	if c.maxOpenReadConns < 0 {
		c.maxOpenReadConns = defaultMaxOpenReadConns()
	}
	return c
}

// defaultMaxOpenReadConns is the size of the read pool.
//
// The read pool scales with the number of the processors: the reads of the
// business run next to each other.
func defaultMaxOpenReadConns() int {
	return max(10, 2*runtime.NumCPU())
}

// Store is the handle of the primary database.
//
// It owns the write pool, the read pool and the batch writer. The pools
// belong to the store: the business gets the writer and the reads, not the
// handles of the pools.
type Store struct {
	drv    *driver.Driver
	write  *sql.DB
	read   *sql.DB
	writer *batch.Writer
	gate   driver.Quiescer
	// slow is the log of the slow statements. It is nil when the log is
	// off.
	slow *slowLog

	// openedAt is the time the store was opened.
	openedAt time.Time
	// reads is the number of the queries the business ran on the read
	// pool.
	reads atomic.Uint64

	// statsMu guards the sampling state below.
	statsMu sync.Mutex
	// samples holds the samples of the window of the statistics.
	samples samples
	// writeLatency counts the latencies of the write operations.
	writeLatency histogram
	// readLatency counts the latencies of the queries.
	readLatency histogram

	closeOnce sync.Once
}

// Open opens the primary database.
//
// The driver captures the changes of the database, the batch writer writes
// them and the read pool serves the reads of the business.
//
// The options that the caller does not set keep their default.
//
// The call fails when the DSN or the read DSN is empty, when the read DSN
// cannot be parsed or when the driver does not open the database. A store
// that failed to open holds nothing: the caller may close it.
func Open(ctx context.Context, opts ...Option) (*Store, error) {
	cfg := config{maxOpenReadConns: -1}
	for _, opt := range opts {
		opt(&cfg)
	}
	cfg = cfg.withDefaults()
	if cfg.dsn == "" {
		return nil, errors.New("store: the DSN is empty")
	}
	if cfg.readDSN == "" {
		return nil, errors.New("store: the read DSN is empty")
	}
	// The read pool opens the database read only. The DSN is checked
	// before the driver opens the database: a store that does not open
	// holds no pool.
	if _, err := conn.ReadOnlyDSN(cfg.readDSN); err != nil {
		return nil, err
	}

	gate := conn.NewGate()

	// The log of the slow statements. It watches the connections of both
	// pools.
	var slow *slowLog
	if cfg.slowLog {
		slow = newSlowLog(cfg.slowThreshold, cfg.slowWriter)
	}

	s := &Store{gate: gate, slow: slow, openedAt: time.Now()}

	// The observer of the connections is always there: the histogram of the
	// latencies of the reads needs it, and the log of the slow statements
	// is fed by it as well. It comes after the options of the caller, so
	// that nobody replaces it.
	dopts := append([]driver.Option{
		driver.WithDSN(cfg.dsn),
		driver.WithBusyTimeout(cfg.busyTimeout),
		driver.WithQuiescer(gate),
	}, cfg.driver...)
	dopts = append(dopts, driver.WithSlowObserver(s.observe))
	d, err := driver.Open(ctx, dopts...)
	if err != nil {
		if slow != nil {
			slow.close()
		}
		return nil, err
	}
	s.drv = d

	// The write pool. It holds a single connection: the batch writer is
	// the only writer of the database.
	s.write = sql.OpenDB(d.Connector())
	s.write.SetMaxOpenConns(cfg.maxOpenConns)
	s.write.SetMaxIdleConns(cfg.maxOpenConns)

	// The read pool. Its connections are read only: they write nothing and
	// they checkpoint nothing.
	copts := []conn.Option{
		conn.WithGate(gate),
		conn.WithBusyTimeout(cfg.busyTimeout),
		conn.WithReadOnly(),
		conn.WithSlowObserver(s.observe),
	}
	read, err := conn.New(cfg.readDSN, copts...)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	s.read = sql.OpenDB(read)
	s.read.SetMaxOpenConns(cfg.maxOpenReadConns)
	if cfg.maxOpenReadConns > 0 {
		s.read.SetMaxIdleConns(cfg.maxOpenReadConns)
	}

	// The writer reports the latency of every write operation it ran: the
	// histogram of the writes holds them. After a commit the driver writes
	// the acknowledged frames of the WAL back, so that a steady writer
	// restarts the log the way SQLite does.
	bopts := append([]batch.Option{}, cfg.batch...)
	bopts = append(bopts,
		batch.WithLatencyObserver(s.writeLatency.observe),
		batch.WithAfterCommit(func(ctx context.Context) {
			s.drv.CheckpointAfterCommit(ctx)
		}),
	)
	s.writer, err = batch.New(s.write, bopts...)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// observe is the observer of the connections of the store.
//
// The queries of the read pool go into the histogram of the latencies of the
// reads. The statements that took longer than the threshold go into the log
// of the slow statements.
//
// The observer runs on the path of the business: it must not block and it
// must not panic.
func (s *Store) observe(ev conn.SlowEvent) {
	if ev.Pool == conn.PoolRead && ev.Kind == conn.KindQuery {
		s.readLatency.observe(ev.Duration)
	}
	if s.slow != nil {
		s.slow.observe(ev)
	}
}

// Write hands an action to the writer.
//
// The action runs in the transaction of its batch. It reads through the
// transaction it is given, a read on another connection sees the state
// before the batch. It must not end the transaction, the writer commits it
// when the action is done.
//
// An action must not read through the read pool: the read waits for the gate
// while the business is quiesced, and the quiesce waits for the action.
//
// The ticket settles the result of the action: the caller waits for the
// commit of the batch with Await.
func (s *Store) Write(ctx context.Context, fn func(*batch.Tx) error) (*batch.Ticket, error) {
	return s.writer.Exec(ctx, fn)
}

// Query runs a query on the read pool.
//
// The rows hold a read mark on the log until they are closed. A quiesce
// waits for them, so the caller closes the rows as soon as it has them.
//
// The read pool holds no transaction and writes nothing: a statement that
// changes the database fails with the error of SQLite.
//
// The call waits for the gate while the business is quiesced: it follows the
// context of the caller and fails when the context is done first.
//
// The query counts in the statistics of the store, whether it succeeds or
// it fails.
func (s *Store) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	s.reads.Add(1)
	return s.read.QueryContext(ctx, query, args...)
}

// QueryRow runs a query on the read pool.
//
// The error of the query is reported by the scan of the row.
//
// The call waits for the gate while the business is quiesced: it follows the
// context of the caller and fails when the context is done first.
//
// The query counts in the statistics of the store, whether it succeeds or
// it fails.
func (s *Store) QueryRow(ctx context.Context, query string, args ...any) *sql.Row {
	s.reads.Add(1)
	return s.read.QueryRowContext(ctx, query, args...)
}

// Quiesce stops the business connections.
//
// The statements that run outside of a transaction wait for the resume
// instead of failing, so that the window in which nothing runs stays free of
// errors. The statements of a transaction that is already open are let
// through, so that the transaction can finish.
//
// The call returns once the transactions and the rows that were in flight
// have finished. When the context is done before that, the call returns the
// error of the context and the gate stays closed: the caller has to resume
// it.
func (s *Store) Quiesce(ctx context.Context) error {
	return s.gate.Quiesce(ctx)
}

// Resume lets the business connections continue.
func (s *Store) Resume() {
	s.gate.Resume()
}

// Driver returns the driver of the primary database.
//
// The driver captures the changes of the primary database. The consumer of
// the relay takes it: the store does not capture anything itself.
func (s *Store) Driver() *driver.Driver {
	return s.drv
}

// Close stops the store.
//
// The writer is drained first: the actions that were submitted before the
// close run and their tickets settle. Then the pools are closed and the
// driver stops. The log of the slow statements goes last: the events that
// the business produced before the close are written before the call
// returns.
//
// The call returns the errors of the writer, of the pools and of the driver.
func (s *Store) Close() error {
	var err error
	s.closeOnce.Do(func() {
		// The gate opens: the statements that wait for the resume do not
		// wait forever.
		s.gate.Resume()
		if s.writer != nil {
			err = s.writer.Close()
		}
		if s.write != nil {
			err = errors.Join(err, s.write.Close())
		}
		if s.read != nil {
			err = errors.Join(err, s.read.Close())
		}
		if s.drv != nil {
			err = errors.Join(err, s.drv.Close())
		}
		if s.slow != nil {
			s.slow.close()
		}
	})
	return err
}
