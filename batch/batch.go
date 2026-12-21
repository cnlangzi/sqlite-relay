// Package batch writes to a SQLite database in batches.
//
// The writer collects the actions of the callers and commits them in one
// transaction. A page that several actions dirty is written to the
// write-ahead log once, so the number of transactions and the growth of the
// log drop.
//
// The writer works on the *sql.DB it is given. It opens no connection of its
// own.
//
// The library holds no writer of its own: the caller creates one and shares
// it over the process, a package level variable or a dependency injection.
// SQLite has one writer, two writers of a process fight for the write lock.
//
// An action runs inside the transaction of its batch. The transaction
// belongs to the writer: the statements that take it over are refused, and
// the action that tried it fails. It must read through the transaction it
// is given, a read on another connection sees the state before the batch.
// It must not keep the transaction, the writer commits it when the action
// is done.
//
// Each action of a batch runs behind a SAVEPOINT. An action that fails or
// panics rolls back to its savepoint: only that action gets its error, the
// other actions of the batch continue and the writes that succeeded land
// when the batch commits. An action that did not run at all reports
// ErrNotExecuted: it never ran and it had no effect outside the database.
//
// Some errors roll the whole transaction back, not only the current
// statement: sqlite3_interrupt when the context of an action is cancelled,
// INSERT/UPDATE OR ROLLBACK, RAISE(ROLLBACK) in a trigger, and errors such
// as SQLITE_FULL, SQLITE_IOERR and SQLITE_NOMEM. When the connection is back
// in autocommit after an action, the writes of the batch are gone: the
// actions that ran get ErrBatchFailed, the ones that did not run get
// ErrNotExecuted. A commit that fails is the same: every action of the
// batch gets ErrBatchFailed.
//
// The writer takes the actions of the next batch while it runs the current
// one. The queue holds maxBatchSize actions; a caller waits when it is full.
// The linger of the writer is zero: an idle writer starts a batch as soon as
// the first action arrives, and the actions that arrive while a batch runs
// form the next one. WithMaxLinger adds an extra wait after the first
// action of a batch.
//
// An action of the batch must not hand an action to the writer that runs
// it: the action would wait for a commit that waits for the action.
//
// Every write of the process belongs on the writer. A write that goes
// directly to the pool fights the batch for the write lock of SQLite.
//
// The writer waits at the BEGIN of a batch while the driver is quiesced, so
// a close that comes during a quiesce waits for the resume.
package batch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/sqlstmt"
)

// ErrClosed reports that the writer is closed.
var ErrClosed = errors.New("batch: the writer is closed")

// ErrNotExecuted reports that an action was not executed.
//
// The error of an action that did not run wraps this error, so that the
// caller can tell it from an action that ran and failed.
var ErrNotExecuted = errors.New("batch: the action was not executed")

// ErrBatchFailed reports that the batch of an action was rolled back and
// did not commit.
//
// The error that made the batch fail is wrapped: the error of the action
// that failed or the error of the commit. The error of the action that
// failed does not wrap ErrBatchFailed, so that the caller can tell it from
// the actions that went down with it.
var ErrBatchFailed = errors.New("batch: the batch was rolled back")

// errBatchTimeout reports that a batch took more time than it was allowed
// to.
var errBatchTimeout = errors.New("batch: the batch took too long")

// errTxEnded reports that an action tried to take over the transaction of
// its batch.
//
// The writer owns the transaction: an action that ends it voids the batch.
var errTxEnded = errors.New("batch: the action must not end the transaction of its batch")

// savepoint is the name of the savepoint of an action.
const savepoint = "batch_action"

// config holds the values of the options of a writer.
type config struct {
	// maxBatchSize is the number of actions a batch holds at most. It is the
	// number of actions the queue of the writer holds as well.
	maxBatchSize int
	// maxLinger is the time the writer waits for more actions after the
	// first one of a batch arrived.
	maxLinger time.Duration
	// maxTxDuration is the time the transaction of a batch may take from
	// BEGIN to COMMIT. The writer commits the batch at the boundary of an
	// action when the time is up. The actions of the batch that did not run
	// yet fail with ErrNotExecuted, the caller runs them again.
	maxTxDuration time.Duration
	// latencyObservers watch the latencies of the actions that ran.
	latencyObservers []func(time.Duration)
	// afterCommit runs on the goroutine of the writer after a batch
	// committed and before the next batch begins.
	afterCommit func(context.Context)
}

// The defaults of the configuration.
const (
	defaultMaxBatchSize  = 128
	defaultMaxTxDuration = 500 * time.Millisecond
)

// withDefaults fills the values the caller left empty.
func (c config) withDefaults() config {
	if c.maxBatchSize <= 0 {
		c.maxBatchSize = defaultMaxBatchSize
	}
	if c.maxTxDuration <= 0 {
		c.maxTxDuration = defaultMaxTxDuration
	}
	return c
}

// Option sets a value of the configuration of a writer.
type Option func(*config)

// WithMaxBatchSize sets the number of actions a batch holds at most.
//
// The queue of the writer holds the same number of actions.
func WithMaxBatchSize(n int) Option {
	return func(c *config) {
		c.maxBatchSize = n
	}
}

// WithMaxLinger sets the time the writer waits for more actions after the
// first one of a batch arrived.
//
// The default is zero: the writer starts a batch as soon as the first
// action arrives.
func WithMaxLinger(d time.Duration) Option {
	return func(c *config) {
		c.maxLinger = d
	}
}

// WithMaxTxDuration sets the time the transaction of a batch may take from
// BEGIN to COMMIT. The writer commits the batch at the boundary of an action
// when the time is up. The actions of the batch that did not run yet fail
// with ErrNotExecuted, the caller runs them again.
func WithMaxTxDuration(d time.Duration) Option {
	return func(c *config) {
		c.maxTxDuration = d
	}
}

// WithLatencyObserver adds an observer of the latencies of the actions.
//
// The observer is called once for every action that ran: the duration is the
// time from the submission of the action to the end of its batch. It holds
// the wait of the queue, the statements of the action and the commit of the
// batch. A batch that was rolled back ends as well: the actions that ran are
// told, they took their time.
//
// The actions that were skipped are not told: they never touched the
// database.
//
// Several observers may be added: every one of them is called.
//
// The observer runs on the goroutine of the writer: it must not block and it
// must not panic.
func WithLatencyObserver(f func(time.Duration)) Option {
	return func(c *config) {
		c.latencyObservers = append(c.latencyObservers, f)
	}
}

// WithAfterCommit sets the callback the writer runs after a batch committed.
//
// The callback runs on the goroutine of the writer, after the commit of a
// batch and before the next batch begins. It must not panic. A batch that
// did not commit does not call it.
//
// Several callbacks may be added: every one of them is called, in the order
// they were set.
func WithAfterCommit(f func(context.Context)) Option {
	return func(c *config) {
		if f == nil {
			return
		}
		prev := c.afterCommit
		c.afterCommit = func(ctx context.Context) {
			if prev != nil {
				prev(ctx)
			}
			f(ctx)
		}
	}
}

// Tx is the handle of the transaction of a batch that an action gets.
//
// The transaction belongs to the writer: an action may not end it. The
// statements of the transaction run with the context of the action.
type Tx struct {
	tx  *sql.Tx
	ctx context.Context
	// ended reports that the action tried to take over the transaction.
	ended bool
}

// Exec runs a statement in the transaction of the batch.
//
// A statement that takes over the transaction of the batch is refused: the
// writer owns the transaction. A raw commit would put the writes of the
// batch in the database behind the back of the writer, and the batch could
// not be rolled back anymore.
func (t *Tx) Exec(query string, args ...any) (sql.Result, error) {
	if sqlstmt.TransactionControl(query) {
		t.ended = true
		return nil, errTxEnded
	}
	return t.tx.ExecContext(t.ctx, query, args...)
}

// Query runs a query in the transaction of the batch.
//
// A statement that takes over the transaction of the batch is refused: the
// writer owns the transaction.
func (t *Tx) Query(query string, args ...any) (*sql.Rows, error) {
	if sqlstmt.TransactionControl(query) {
		t.ended = true
		return nil, errTxEnded
	}
	return t.tx.QueryContext(t.ctx, query, args...)
}

// QueryRow runs a query in the transaction of the batch.
//
// A statement that takes over the transaction of the batch is refused: the
// row holds an error that says why, the scan of the caller reports it.
func (t *Tx) QueryRow(query string, args ...any) *sql.Row {
	if sqlstmt.TransactionControl(query) {
		t.ended = true
		return t.tx.QueryRowContext(t.ctx, refusedQuery)
	}
	return t.tx.QueryRowContext(t.ctx, query, args...)
}

// refusedQuery is the query that QueryRow runs when an action tries to take
// over the transaction.
//
// The query fails on purpose, so that the row holds the error of the
// refusal when the caller scans it.
const refusedQuery = `SELECT 1 FROM "the action must not end the transaction of its batch"`

// Ticket is the handle of an action that was submitted.
type Ticket struct {
	done chan struct{}
	err  error
}

// Await waits for the batch of the action to commit.
//
// The context bounds the wait and nothing else. When it is done first, Await
// returns its error and the ticket keeps the result of the action, a later
// Await returns it.
//
// The error of the ticket is nil when the action ran and its batch
// committed. It is the error of the action when the action failed. It wraps
// ErrBatchFailed when the batch was rolled back because of another action
// or because the commit failed. It wraps ErrNotExecuted when the action
// did not run at all.
func (t *Ticket) Await(ctx context.Context) error {
	// The result of a batch that is done wins over the context.
	select {
	case <-t.done:
		return t.err
	default:
	}
	select {
	case <-t.done:
		return t.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// settle hands the result of the action to the ticket.
func (t *Ticket) settle(err error) {
	t.err = err
	close(t.done)
}

// Stats is a snapshot of the counters of the writer.
type Stats struct {
	// Batches is the number of batches the writer dispatched.
	Batches uint64
	// Ops is the number of actions that were executed.
	Ops uint64
	// FailedOps is the number of executed actions whose write did not
	// survive.
	FailedOps uint64
	// SkippedOps is the number of actions that were not executed.
	SkippedOps uint64
	// QueueLen is the number of actions that wait in the queue.
	QueueLen int
}

// Writer writes to a database in batches.
//
// One goroutine owns the writer. It takes the actions out of the queue,
// puts them into a transaction and commits it. The batches run one after the
// other, so the write lock of SQLite belongs to the writer alone.
type Writer struct {
	db  *sql.DB
	cfg config

	mu        sync.Mutex
	queue     []*pending
	closing   bool
	draining  bool
	changed   chan struct{}
	submitted sync.WaitGroup

	ctx    context.Context
	cancel context.CancelFunc

	closeOnce sync.Once
	wg        sync.WaitGroup

	batches    atomic.Uint64
	ops        atomic.Uint64
	failedOps  atomic.Uint64
	skippedOps atomic.Uint64
}

// pending is an action that waits in the queue.
type pending struct {
	ctx    context.Context
	action func(*Tx) error
	ticket *Ticket

	// submittedAt is the time the action was handed to the writer. It is
	// the zero time when nobody watches the latencies.
	submittedAt time.Time
	// started reports that the action ran.
	started bool
	// err is the result of the action.
	err error
}

// New starts a writer that batches the actions of the callers.
//
// The writer uses the connections of db and opens none of its own. The db is
// the write pool of the caller.
//
// The options that the caller does not set keep their default. A value that
// is not greater than zero is a value that was not set, except the linger:
// a linger of zero is the default and starts a batch as soon as the first
// action arrives.
func New(db *sql.DB, opts ...Option) (*Writer, error) {
	if db == nil {
		return nil, errors.New("batch: the database is nil")
	}
	cfg := config{}
	for _, opt := range opts {
		opt(&cfg)
	}
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	w := &Writer{
		db:      db,
		cfg:     cfg,
		changed: make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
	}
	w.wg.Add(1)
	go w.run()
	return w, nil
}

// Exec hands an action to the writer.
//
// The context is the life of the action. The call waits for the writer to
// take the action as long as the context is alive, and the writer skips the
// action when the context is done before the action runs.
//
// The writer runs the actions of a batch one after the other in one
// transaction. While it runs a batch, it takes the actions of the next one
// into the queue. An action of the batch must not call Exec: it would wait
// for a commit that waits for the action.
func (w *Writer) Exec(ctx context.Context, action func(*Tx) error) (*Ticket, error) {
	if action == nil {
		return nil, errors.New("batch: the action is nil")
	}
	if ctx == nil {
		return nil, errors.New("batch: the context is nil")
	}
	p := &pending{ctx: ctx, action: action, ticket: &Ticket{done: make(chan struct{})}}
	if len(w.cfg.latencyObservers) > 0 {
		// The clock is read only when somebody watches the latencies: the
		// writer reads no clock for an action that nobody asked about.
		p.submittedAt = time.Now()
	}

	w.mu.Lock()
	if w.closing {
		w.mu.Unlock()
		return nil, ErrClosed
	}
	w.submitted.Add(1)
	w.mu.Unlock()
	defer w.submitted.Done()

	for {
		w.mu.Lock()
		if w.closing {
			w.mu.Unlock()
			return nil, ErrClosed
		}
		if len(w.queue) < w.cfg.maxBatchSize {
			w.queue = append(w.queue, p)
			w.notifyLocked()
			w.mu.Unlock()
			return p.ticket, nil
		}
		ch := w.changed
		w.mu.Unlock()

		// The queue is full: the caller waits for room until it gives up.
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// notifyLocked wakes the waiters after a change of the state.
//
// The channel of the current state is closed and replaced, so that every
// waiter sees the change. The caller holds the lock.
func (w *Writer) notifyLocked() {
	close(w.changed)
	w.changed = make(chan struct{})
}

// Stats returns the counters of the writer.
func (w *Writer) Stats() Stats {
	w.mu.Lock()
	queueLen := len(w.queue)
	w.mu.Unlock()
	return Stats{
		Batches:    w.batches.Load(),
		Ops:        w.ops.Load(),
		FailedOps:  w.failedOps.Load(),
		SkippedOps: w.skippedOps.Load(),
		QueueLen:   queueLen,
	}
}

// Close stops the writer.
//
// The queue is drained: the actions that were submitted before the close
// run and their tickets settle. An exec that comes after the close fails
// with ErrClosed.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closing = true
		w.notifyLocked()
		w.mu.Unlock()
		// The execs that are in flight put their action into the queue
		// or give up before the drain starts.
		w.submitted.Wait()
		w.mu.Lock()
		w.draining = true
		w.notifyLocked()
		w.mu.Unlock()
		w.wg.Wait()
		// The cancel comes after the drain: the writer may not abort a
		// batch that is in flight.
		w.cancel()
	})
	return nil
}

// run is the goroutine of the writer.
//
// It takes the actions out of the queue, one batch at a time, and commits
// them.
func (w *Writer) run() {
	defer w.wg.Done()
	for {
		batch, ok := w.nextBatch()
		if !ok {
			return
		}
		w.dispatch(batch)
	}
}

// nextBatch waits for the actions of the next batch.
//
// It returns the actions of the batch, or false when the writer is closing
// and no action is left.
func (w *Writer) nextBatch() ([]*pending, bool) {
	if !w.waitFirst() {
		return nil, false
	}
	if w.cfg.maxLinger > 0 {
		// The batch is complete when it holds maxBatchSize actions or when
		// the linger is over.
		deadline := time.Now().Add(w.cfg.maxLinger)
		for {
			w.mu.Lock()
			full := len(w.queue) >= w.cfg.maxBatchSize
			draining := w.draining
			ch := w.changed
			w.mu.Unlock()
			if full || draining || !time.Now().Before(deadline) {
				break
			}
			w.waitChange(ch, deadline)
		}
	}
	w.mu.Lock()
	n := len(w.queue)
	if n > w.cfg.maxBatchSize {
		n = w.cfg.maxBatchSize
	}
	batch := make([]*pending, n)
	copy(batch, w.queue[:n])
	if n == len(w.queue) {
		w.queue = nil
	} else {
		rest := make([]*pending, len(w.queue)-n)
		copy(rest, w.queue[n:])
		w.queue = rest
	}
	w.notifyLocked()
	w.mu.Unlock()
	return batch, true
}

// waitFirst waits until an action is in the queue.
//
// It returns false when the writer is closing and the queue is empty.
func (w *Writer) waitFirst() bool {
	for {
		w.mu.Lock()
		if len(w.queue) > 0 {
			w.mu.Unlock()
			return true
		}
		if w.draining {
			w.mu.Unlock()
			return false
		}
		ch := w.changed
		w.mu.Unlock()
		<-ch
	}
}

// waitChange waits until the state of the writer changes or the deadline is
// over.
//
// The channel is the one the caller read with the state: a change that comes
// after the read closes it.
func (w *Writer) waitChange(ch <-chan struct{}, deadline time.Time) {
	delay := time.Until(deadline)
	if delay <= 0 {
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
	}
}

// dispatch runs the actions of a batch in one transaction.
//
// Each action runs behind a SAVEPOINT. An action that fails rolls back to
// its savepoint and the rest of the batch continues. An error that rolls
// the whole transaction back takes every write of the batch with it.
func (w *Writer) dispatch(batch []*pending) {
	w.batches.Add(1)

	conn, err := w.db.Conn(w.ctx)
	if err != nil {
		for _, op := range batch {
			op.err = &actionError{err: err}
		}
		w.settle(batch)
		return
	}
	defer func() { _ = conn.Close() }()

	tx, err := conn.BeginTx(w.ctx, nil)
	if err != nil {
		// The batch never ran: every action of it is not executed.
		for _, op := range batch {
			op.err = &actionError{err: err}
		}
		w.settle(batch)
		return
	}

	deadline := time.Now().Add(w.cfg.maxTxDuration)
	var failure error
	// failed is the place of the action that failed in the batch, -1 when
	// the failure is not the fault of an action.
	failed := -1
	rolledBack := false
	for i, op := range batch {
		if err := op.ctx.Err(); err != nil {
			// The caller gave up before the action ran: the action is
			// skipped, it does not take the batch down.
			op.err = &actionError{err: err}
			continue
		}
		if time.Now().After(deadline) {
			// The batch has taken its time: the rest of it does not run.
			for _, rest := range batch[i:] {
				rest.err = &actionError{err: errBatchTimeout}
			}
			break
		}
		if _, err := tx.ExecContext(w.ctx, "SAVEPOINT "+savepoint); err != nil {
			failure = err
			failed = i
			rolledBack = true
			op.started = true
			w.ops.Add(1)
			op.err = err
			break
		}
		op.started = true
		w.ops.Add(1)
		btx := &Tx{tx: tx, ctx: op.ctx}
		err := call(op.action, btx)
		if err == nil && btx.ended {
			err = errTxEnded
		}
		if err != nil {
			op.err = err
			if auto, aerr := connAutoCommit(conn); aerr != nil || auto {
				// The error rolled the whole transaction back.
				failure = err
				failed = i
				rolledBack = true
				break
			}
			if _, rerr := tx.ExecContext(w.ctx, "ROLLBACK TO "+savepoint); rerr != nil {
				failure = rerr
				failed = i
				rolledBack = true
				break
			}
			if _, rerr := tx.ExecContext(w.ctx, "RELEASE "+savepoint); rerr != nil {
				failure = rerr
				failed = i
				rolledBack = true
				break
			}
			continue
		}
		if _, err := tx.ExecContext(w.ctx, "RELEASE "+savepoint); err != nil {
			op.err = err
			failure = err
			failed = i
			rolledBack = true
			break
		}
	}

	if !rolledBack && failure == nil {
		if err := tx.Commit(); err != nil {
			failure = err
			failed = -1
			rolledBack = true
		}
	} else {
		_ = tx.Rollback()
	}
	if !rolledBack && failure == nil && w.cfg.afterCommit != nil {
		w.cfg.afterCommit(w.ctx)
	}
	w.reportLatencies(batch)
	if rolledBack {
		w.settleFailure(batch, failure, failed)
	}
	w.settle(batch)
}

// connAutoCommit reports whether the connection of the batch is back in
// autocommit.
func connAutoCommit(conn *sql.Conn) (bool, error) {
	var auto bool
	var found bool
	err := conn.Raw(func(dc any) error {
		c, ok := dc.(interface{ AutoCommit() bool })
		if !ok {
			return fmt.Errorf("batch: the connection does not report autocommit")
		}
		auto = c.AutoCommit()
		found = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if !found {
		return false, errors.New("batch: the connection does not report autocommit")
	}
	return auto, nil
}

// reportLatencies tells the observers how long the actions of a batch took.
//
// The duration is the time from the submission of the action to the end of
// the batch: it holds the wait of the queue, the statements of the action
// and the commit of the batch. A batch that was rolled back ends as well:
// the actions that ran are told. The actions that were skipped are not told:
// they never touched the database.
func (w *Writer) reportLatencies(batch []*pending) {
	if len(w.cfg.latencyObservers) == 0 {
		return
	}
	for _, op := range batch {
		if !op.started {
			continue
		}
		d := time.Since(op.submittedAt)
		for _, observe := range w.cfg.latencyObservers {
			observe(d)
		}
	}
}

// settleFailure hands the result of a batch that failed to its tickets.
//
// The action that failed keeps its own error. The actions that ran get the
// error of the batch, the ones that did not run get it with ErrNotExecuted
// on top. An action that was skipped before the failure keeps the reason
// why it did not run.
func (w *Writer) settleFailure(batch []*pending, failure error, failed int) {
	batchErr := &batchError{index: failed, err: failure}
	for i, op := range batch {
		switch {
		case !op.started && op.err != nil:
			// The action was skipped before the failure: it keeps the
			// reason why it did not run.
		case !op.started:
			op.err = &actionError{err: batchErr}
		case i == failed:
			if op.err == nil {
				op.err = failure
			}
		default:
			if op.err == nil {
				op.err = batchErr
			}
		}
	}
}

// settle hands the result of the actions of a batch to their tickets.
func (w *Writer) settle(batch []*pending) {
	for _, op := range batch {
		if op.started {
			if op.err != nil {
				w.failedOps.Add(1)
			}
		} else {
			w.skippedOps.Add(1)
		}
		op.ticket.settle(op.err)
	}
}

// call runs the action of a batch.
//
// A panic of the action is caught and turned into an error, so that the
// action fails instead of the writer.
func call(action func(*Tx) error, tx *Tx) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("batch: the action panicked: %v", r)
		}
	}()
	return action(tx)
}

// batchError reports that the batch was rolled back and did not commit.
//
// The error that made the batch fail is wrapped. When an action of the
// batch failed, the place of the action in the batch is part of the
// message, so that the caller can find the action that has to be looked at.
type batchError struct {
	// index is the place of the action that failed in the batch, counted
	// from zero. It is -1 when no action failed, the commit of the batch
	// failed.
	index int
	err   error
}

func (e *batchError) Error() string {
	if e.index < 0 {
		return fmt.Sprintf("%v: %v", ErrBatchFailed, e.err)
	}
	return fmt.Sprintf("%v, the action %d of the batch failed: %v", ErrBatchFailed, e.index+1, e.err)
}

// Unwrap returns the error that made the batch fail and ErrBatchFailed.
func (e *batchError) Unwrap() []error {
	return []error{e.err, ErrBatchFailed}
}

// actionError reports that an action was not executed.
//
// The reason why the action did not run is wrapped as well.
type actionError struct {
	err error
}

func (e *actionError) Error() string {
	if e.err == nil {
		return ErrNotExecuted.Error()
	}
	return e.err.Error() + ": " + ErrNotExecuted.Error()
}

// Unwrap returns the reason of the failure and ErrNotExecuted.
func (e *actionError) Unwrap() []error {
	if e.err == nil {
		return []error{ErrNotExecuted}
	}
	return []error{e.err, ErrNotExecuted}
}
