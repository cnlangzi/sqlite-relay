// Package conn opens the connections to a SQLite database.
//
// The connections carry the invariants of the database: the journal mode of
// the log, the automatic checkpoint that is switched off and the WAL hook
// that announces the commits to the driver.
//
// The connections of the business wait for the gate before they run a
// statement outside of a transaction. A statement of a transaction that is
// already open is let through, so that the transaction can finish. The gate
// counts the transactions and the rows that are in flight, so that a quiesce
// can wait for them to drain.
package conn

import (
	"context"
	"sync"
	"time"
)

// Gate holds the statements of the connections back while the business is
// quiesced.
//
// The connector waits for the gate before it runs a statement outside of a
// transaction, and it counts the transactions and the rows that are in
// flight.
type Gate interface {
	// Acquire blocks until the gate opens and counts the caller as work in
	// flight.
	//
	// The count grows under the same lock as the check of the gate: a
	// quiesce cannot miss the work that starts while it drains.
	Acquire(ctx context.Context) error
	// Release reports that the caller is done.
	Release()
}

// Quiescer stops and resumes the business connections.
//
// The quiescer of the business connections is the gate of the connections
// with the operations that close and open it.
//
// A checkpoint of the driver holds the connections for the time of its
// checkpoint. The hold belongs to the driver: a business that is quiesced
// keeps its gate closed when the hold is given back.
type Quiescer interface {
	Gate

	// Quiesce closes the gate and waits for the work in flight to drain.
	Quiesce(ctx context.Context) error
	// Resume opens the gate.
	Resume()
	// Quiesced reports whether the gate is closed.
	Quiesced() bool
	// Hold closes the gate for the caller and waits for the work in flight
	// to drain. The returned function gives the hold back.
	//
	// The holds are exclusive: a hold that is in place is not given back by
	// another holder.
	Hold(ctx context.Context) (func(), error)
}

// drainInterval is the time a quiesce waits between two looks at the work
// that is in flight.
const drainInterval = 5 * time.Millisecond

// gate is the implementation of the quiescer.
//
// The gate has two holders: the quiesce of the business and the hold of a
// checkpoint. Each of them opens the gate on its own, so that the holder
// never opens a gate that the other one holds.
type gate struct {
	mu sync.Mutex
	// closed is the quiesce of the business.
	closed bool
	// held is the hold of a checkpoint.
	held bool
	// resume is closed when the gate opens again.
	resume chan struct{}
	// inflight is the number of the transactions and the rows that are in
	// flight.
	inflight int
}

// NewGate returns the quiescer of the business connections.
func NewGate() Quiescer {
	return &gate{resume: make(chan struct{})}
}

// Quiesce closes the gate and waits for the work in flight to drain.
//
// The gate stays closed when the context is done before the work drained:
// the caller has to resume it.
func (g *gate) Quiesce(ctx context.Context) error {
	g.mu.Lock()
	if !g.closed {
		g.block()
		g.closed = true
	}
	g.mu.Unlock()
	return g.drain(ctx)
}

// Resume opens the gate.
func (g *gate) Resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		return
	}
	g.closed = false
	g.open()
}

// Hold closes the gate for the caller and waits for the work in flight to
// drain.
//
// The returned function gives the hold back. The hold belongs to the caller:
// the gate stays closed when the business is quiesced.
func (g *gate) Hold(ctx context.Context) (func(), error) {
	g.mu.Lock()
	if !g.held {
		g.block()
		g.held = true
	}
	g.mu.Unlock()
	if err := g.drain(ctx); err != nil {
		// The hold is given back: the caller of the hold must not leave a
		// gate closed that nobody owns.
		g.releaseHold()
		return nil, err
	}
	return g.releaseHold, nil
}

// releaseHold gives the hold back.
func (g *gate) releaseHold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.held {
		return
	}
	g.held = false
	g.open()
}

// Quiesced reports whether the gate is closed.
func (g *gate) Quiesced() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocked()
}

// Acquire blocks until the gate opens and counts the caller as work in
// flight.
//
// The count grows under the same lock as the check of the gate: a quiesce
// that drains the gate cannot miss the work that starts in between.
func (g *gate) Acquire(ctx context.Context) error {
	for {
		g.mu.Lock()
		if !g.blocked() {
			g.inflight++
			g.mu.Unlock()
			return nil
		}
		resume := g.resume
		g.mu.Unlock()
		select {
		case <-resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Release reports that the caller is done.
func (g *gate) Release() {
	g.mu.Lock()
	if g.inflight > 0 {
		g.inflight--
	}
	g.mu.Unlock()
}

// drain waits until the work in flight is over.
func (g *gate) drain(ctx context.Context) error {
	for {
		g.mu.Lock()
		inflight := g.inflight
		g.mu.Unlock()
		if inflight == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(drainInterval):
		}
	}
}

// blocked reports whether the gate holds the statements back. The caller
// holds the lock.
func (g *gate) blocked() bool {
	return g.closed || g.held
}

// block prepares the gate for the waiters. The caller holds the lock.
//
// The channel of the waiters is replaced when the gate opens: the waiters of
// the closed gate wake up.
func (g *gate) block() {
	if g.blocked() {
		// The gate is closed already: the waiters continue to wait.
		return
	}
	g.resume = make(chan struct{})
}

// open opens the gate when no holder holds it. The caller holds the lock.
func (g *gate) open() {
	if g.blocked() {
		return
	}
	close(g.resume)
}
