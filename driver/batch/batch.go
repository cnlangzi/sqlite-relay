// Package batch writes to a SQLite database in batches.
//
// The writer collects the operations of the callers and commits them in one
// transaction. A page that several operations dirty is written to the
// write-ahead log once, so the number of transactions and the growth of the
// log drop.
//
// The writer works on the *sql.DB it is given, the pool of the driver. It
// opens no connection of its own.
//
// The Run function of an operation runs inside the transaction of its batch.
// It must not begin, commit, roll back or savepoint the transaction itself,
// neither with SQL nor with the methods of *sql.Tx: an operation that ends
// the transaction voids the whole batch. It must read through the
// transaction it is given, a read on another connection sees the state
// before the batch. It must not keep the transaction, the writer commits it
// when the operation is done.
//
// Every write of the process belongs on the writer. A write that goes
// directly to the pool fights the batch for the write lock of SQLite.
//
// The writer waits at the BEGIN of a batch while the driver is quiesced, so
// a close that comes during a quiesce waits for the resume.
//
// The keys of an operation are reserved for the invalidation of a read
// cache. This version ignores them.
package batch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ErrClosed reports that the writer is closed.
var ErrClosed = errors.New("batch: the writer is closed")

// ErrNotExecuted reports that an operation was not executed.
//
// The error of an operation that did not run wraps this error, so that the
// caller can tell it from an operation that ran and failed.
var ErrNotExecuted = errors.New("batch: the operation was not executed")

// errBatchTimeout reports that a batch took more time than it was allowed
// to.
var errBatchTimeout = errors.New("batch: the batch took too long")

// Config configures a Writer.
type Config struct {
	// MaxBatch is the number of operations a batch holds at most.
	MaxBatch int
	// Linger is the time the writer waits for more operations after the
	// first one of a batch arrived.
	Linger time.Duration
	// MaxDuration is the time the transaction of a batch may take from
	// BEGIN to COMMIT. The writer commits the batch at the boundary of an
	// operation when the time is up. The operations of the batch that did
	// not run yet fail with ErrNotExecuted, the caller submits them again.
	MaxDuration time.Duration
	// QueueSize is the number of operations the queue of the writer holds.
	QueueSize int
}

// The defaults of the configuration.
const (
	defaultMaxBatch    = 128
	defaultLinger      = time.Millisecond
	defaultMaxDuration = 50 * time.Millisecond
	defaultQueueSize   = 1024
)

// withDefaults fills the fields the caller left empty.
func (c Config) withDefaults() Config {
	if c.MaxBatch <= 0 {
		c.MaxBatch = defaultMaxBatch
	}
	if c.Linger <= 0 {
		c.Linger = defaultLinger
	}
	if c.MaxDuration <= 0 {
		c.MaxDuration = defaultMaxDuration
	}
	if c.QueueSize <= 0 {
		c.QueueSize = defaultQueueSize
	}
	return c
}

// Key names a row of a table.
//
// The keys are reserved for the invalidation of a read cache. This version
// ignores them.
type Key struct {
	// Table is the name of the table the row belongs to.
	Table string
	// PK is the primary key of the row.
	PK []any
}

// Op is a write operation of a caller.
type Op struct {
	// Run does the work of the operation inside the transaction of its
	// batch.
	Run func(*sql.Tx) error
	// Keys names the rows the operation writes. The field is reserved, this
	// version ignores it.
	Keys []Key
}

// Ticket is the handle of an operation that was submitted.
type Ticket struct {
	done chan struct{}
	err  error
}

// Await waits for the batch of the operation to commit.
//
// The context bounds the wait and nothing else. When it is done first, Await
// returns its error and the ticket keeps the result of the operation, a
// later Await returns it.
//
// The error of the ticket is nil when the operation ran and its batch
// committed. It is the error of the operation when the operation failed. It
// wraps ErrNotExecuted when the operation did not run at all.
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

// settle hands the result of the operation to the ticket.
func (t *Ticket) settle(err error) {
	t.err = err
	close(t.done)
}

// Stats is a snapshot of the counters of the writer.
type Stats struct {
	// Batches is the number of batches the writer dispatched.
	Batches uint64
	// Ops is the number of operations that were executed.
	Ops uint64
	// FailedOps is the number of executed operations whose write did not
	// survive.
	FailedOps uint64
	// SkippedOps is the number of operations that were not executed.
	SkippedOps uint64
	// QueueLen is the number of operations that wait in the queue.
	QueueLen int
}

// Writer writes to a database in batches.
//
// One goroutine owns the writer. It takes the operations out of the queue,
// puts them into a transaction and commits it. The batches run one after the
// other, so the write lock of SQLite belongs to the writer alone.
type Writer struct {
	db  *sql.DB
	cfg Config

	queue chan *pending
	drain chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closing   bool
	submitted sync.WaitGroup

	closeOnce sync.Once
	wg        sync.WaitGroup

	batches    atomic.Uint64
	ops        atomic.Uint64
	failedOps  atomic.Uint64
	skippedOps atomic.Uint64
}

// pending is an operation that waits in the queue.
type pending struct {
	ctx    context.Context
	op     Op
	ticket *Ticket

	// started reports that the operation ran.
	started bool
	// err is the result of the operation.
	err error
}

// New starts a writer that batches the operations of the callers.
//
// The writer uses the connections of db and opens none of its own. The db is
// the pool of the driver, d.DB().
func New(db *sql.DB, cfg Config) (*Writer, error) {
	if db == nil {
		return nil, errors.New("batch: the database is nil")
	}
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	w := &Writer{
		db:     db,
		cfg:    cfg,
		queue:  make(chan *pending, cfg.QueueSize),
		drain:  make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
	w.wg.Add(1)
	go w.run()
	return w, nil
}

// Submit hands an operation to the writer.
//
// The context is the life of the operation. The submit waits for room in the
// queue as long as the context is alive, and the writer skips the operation
// when the context is done before the operation runs.
func (w *Writer) Submit(ctx context.Context, op Op) (*Ticket, error) {
	if op.Run == nil {
		return nil, errors.New("batch: the operation has no Run function")
	}
	if ctx == nil {
		return nil, errors.New("batch: the context is nil")
	}
	p := &pending{ctx: ctx, op: op, ticket: &Ticket{done: make(chan struct{})}}

	w.mu.Lock()
	if w.closing {
		w.mu.Unlock()
		return nil, ErrClosed
	}
	w.submitted.Add(1)
	w.mu.Unlock()
	defer w.submitted.Done()

	// The queue has room: the operation goes in right away.
	select {
	case w.queue <- p:
		return p.ticket, nil
	default:
	}
	// The queue is full: the submit waits for room until the caller gives
	// up.
	select {
	case w.queue <- p:
		return p.ticket, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Stats returns the counters of the writer.
func (w *Writer) Stats() Stats {
	return Stats{
		Batches:    w.batches.Load(),
		Ops:        w.ops.Load(),
		FailedOps:  w.failedOps.Load(),
		SkippedOps: w.skippedOps.Load(),
		QueueLen:   len(w.queue),
	}
}

// Close stops the writer.
//
// The queue is drained: the operations that were submitted before the close
// run and their tickets settle. A submit that comes after the close fails
// with ErrClosed.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closing = true
		w.mu.Unlock()
		// The submits that are in flight put their operation into the queue
		// or give up before the drain starts.
		w.submitted.Wait()
		close(w.drain)
		w.wg.Wait()
		// The cancel comes after the drain: the writer may not abort a
		// batch that is in flight.
		w.cancel()
	})
	return nil
}

// run is the goroutine of the writer.
//
// It takes the operations out of the queue, one batch at a time, and commits
// them.
func (w *Writer) run() {
	defer w.wg.Done()
	draining := false
	for {
		var first *pending
		if draining {
			// The writer is closing: the queue is taken as it is.
			select {
			case first = <-w.queue:
			default:
				return
			}
		} else {
			select {
			case first = <-w.queue:
			case <-w.drain:
				draining = true
				continue
			}
		}
		w.dispatch(w.collect(first, draining))
	}
}

// collect fills the batch of the operation that arrived first.
//
// The operations that wait in the queue are taken without blocking. The batch
// is complete when it holds MaxBatch operations or when the linger is over.
func (w *Writer) collect(first *pending, draining bool) []*pending {
	batch := make([]*pending, 0, w.cfg.MaxBatch)
	batch = append(batch, first)
	timer := time.NewTimer(w.cfg.Linger)
	defer timer.Stop()
	for len(batch) < w.cfg.MaxBatch {
		// The operations that wait in the queue are taken without blocking.
		select {
		case op := <-w.queue:
			batch = append(batch, op)
			continue
		default:
		}
		if draining {
			return batch
		}
		select {
		case op := <-w.queue:
			batch = append(batch, op)
		case <-timer.C:
			return batch
		case <-w.drain:
			return batch
		}
	}
	return batch
}

// savepoint is the name of the savepoint of an operation.
//
// The name is used again for the next operation: the savepoint of an
// operation is released before the next one begins.
const savepoint = "batch_op"

// dispatch runs the operations of a batch in one transaction.
//
// Every operation gets a savepoint of its own, so that an operation that
// fails does not take the others down with it. The failure of the batch
// takes all of them down.
func (w *Writer) dispatch(batch []*pending) {
	w.batches.Add(1)

	tx, err := w.db.BeginTx(w.ctx, nil)
	if err != nil {
		// The batch never ran: every operation of it is not executed.
		for _, op := range batch {
			op.err = &opError{err: err}
		}
		w.settle(batch)
		return
	}

	deadline := time.Now().Add(w.cfg.MaxDuration)
	var failure error
	for i, op := range batch {
		if err := op.ctx.Err(); err != nil {
			// The caller gave up before the operation ran.
			op.err = &opError{err: err}
			continue
		}
		if time.Now().After(deadline) {
			// The batch has taken its time: the rest of it does not run.
			for _, rest := range batch[i:] {
				rest.err = &opError{err: errBatchTimeout}
			}
			break
		}
		if _, err := tx.Exec("SAVEPOINT " + savepoint); err != nil {
			failure = err
			break
		}
		op.started = true
		w.ops.Add(1)
		if err := call(op.op.Run, tx); err != nil {
			// The operation failed: only its own writes are rolled back.
			if _, err := tx.Exec("ROLLBACK TO " + savepoint); err != nil {
				failure = err
				break
			}
			op.err = err
		}
		if _, err := tx.Exec("RELEASE " + savepoint); err != nil {
			failure = err
			break
		}
	}

	if failure == nil {
		if err := tx.Commit(); err != nil {
			failure = err
		}
	} else {
		_ = tx.Rollback()
	}
	if failure != nil {
		// The batch failed as a whole: every operation of it gets the same
		// error. The ones that did not run get ErrNotExecuted on top.
		for _, op := range batch {
			if op.started {
				op.err = failure
			} else {
				op.err = &opError{err: failure}
			}
		}
	}
	w.settle(batch)
}

// settle hands the result of the operations of a batch to their tickets.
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

// call runs the operation of a batch.
//
// A panic of the operation is caught and turned into an error, so that the
// rest of the batch can go on.
func call(run func(*sql.Tx) error, tx *sql.Tx) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("batch: the operation panicked: %v", r)
		}
	}()
	return run(tx)
}

// opError reports that an operation was not executed.
//
// The reason why the operation did not run is wrapped as well.
type opError struct {
	err error
}

func (e *opError) Error() string {
	if e.err == nil {
		return ErrNotExecuted.Error()
	}
	return e.err.Error() + ": " + ErrNotExecuted.Error()
}

// Unwrap returns the reason of the failure and ErrNotExecuted.
func (e *opError) Unwrap() []error {
	if e.err == nil {
		return []error{ErrNotExecuted}
	}
	return []error{e.err, ErrNotExecuted}
}
