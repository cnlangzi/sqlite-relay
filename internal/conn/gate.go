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
	// Wait blocks until the gate opens.
	Wait(ctx context.Context) error
	// Enter reports that a transaction or a row is in flight.
	Enter()
	// Leave reports that a transaction or a row is over.
	Leave()
}

// Quiescer stops and resumes the business connections.
//
// The quiescer of the business connections is the gate of the connections
// with the operations that close and open it.
type Quiescer interface {
	Gate

	// Quiesce closes the gate and waits for the work in flight to drain.
	Quiesce(ctx context.Context) error
	// Resume opens the gate.
	Resume()
	// Quiesced reports whether the gate is closed.
	Quiesced() bool
}

// drainInterval is the time a quiesce waits between two looks at the work
// that is in flight.
const drainInterval = 5 * time.Millisecond

// gate is the implementation of the quiescer.
type gate struct {
	mu sync.Mutex
	// closed reports whether the gate holds the statements back.
	closed bool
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
// The gate stays closed when the context is done before the work drained: the
// caller has to resume it.
func (g *gate) Quiesce(ctx context.Context) error {
	g.mu.Lock()
	if !g.closed {
		g.closed = true
		g.resume = make(chan struct{})
	}
	g.mu.Unlock()
	return g.drain(ctx)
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

// Resume opens the gate.
func (g *gate) Resume() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		return
	}
	g.closed = false
	close(g.resume)
}

// Quiesced reports whether the gate is closed.
func (g *gate) Quiesced() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// Wait blocks until the gate opens.
func (g *gate) Wait(ctx context.Context) error {
	for {
		g.mu.Lock()
		if !g.closed {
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

// Enter reports that a transaction or a row is in flight.
func (g *gate) Enter() {
	g.mu.Lock()
	g.inflight++
	g.mu.Unlock()
}

// Leave reports that a transaction or a row is over.
func (g *gate) Leave() {
	g.mu.Lock()
	if g.inflight > 0 {
		g.inflight--
	}
	g.mu.Unlock()
}
