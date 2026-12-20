package snapshot

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestTheAnchorThatFailsClosesTheCaptureAgain checks that the producer
// leaves the capture of the driver as it found it.
//
// The capture was closed before the anchor: the anchor opens it. The chain is
// reset during every attempt of the production, so the anchor never comes
// out and the capture is closed again.
func TestTheAnchorThatFailsClosesTheCaptureAgain(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	cap := newCapture(t, d, sp)
	createTable(t, d)
	insert(t, d, "first")

	// The chain is reset during every attempt of the production.
	reset := &resetCapture{Capture: cap, sp: sp, every: true}
	p, err := New(Config{Dir: t.TempDir(), DatabaseID: "app.db", StreamID: 1}, d, sp, reset)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The chain has no anchor: the capture is closed.
	d.StopCapture()

	if _, _, err := p.Snapshot(context.Background()); err == nil {
		t.Fatal("the producer produced an anchor of a chain that was reset")
	}
	if d.Capturing() {
		t.Error("the capture is open after the anchor failed")
	}
}

// TestTheCopyIsNotBlockedByTheAnchor checks that a copy of the primary
// database does not wait for the anchor of the chain.
//
// The anchor suspends the capture and it takes a long time: a peer that only
// wants a copy of the database does not wait for it.
func TestTheCopyIsNotBlockedByTheAnchor(t *testing.T) {
	d, _ := newTestDriver(t)
	sp := newTestSpool(t, t.TempDir())
	// The capture holds the anchor: the production waits for it.
	cap := newHeldCapture()
	p, err := New(Config{Dir: t.TempDir(), DatabaseID: "app.db", StreamID: 1}, d, sp, cap)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	createTable(t, d)

	anchored := make(chan struct{})
	go func() {
		defer close(anchored)
		_, _, _ = p.Snapshot(context.Background())
	}()
	// The anchor waits for the capture.
	<-cap.held

	// The copy does not wait for the anchor.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, r, err := p.Copy(ctx); err != nil {
		t.Fatalf("Copy: %v", err)
	} else {
		_ = r.Close()
	}

	// The anchor is still held.
	select {
	case <-anchored:
		t.Error("the anchor came out while the copy was taken")
	default:
	}
	cap.release()
	<-anchored
}

// heldCapture holds the capture until the test releases it.
type heldCapture struct {
	// held is closed when the capture was suspended.
	held chan struct{}
	// released is closed when the test lets the capture go.
	released chan struct{}
	once     sync.Once
	onceRel  sync.Once
}

// newHeldCapture returns a capture that holds its caller.
func newHeldCapture() *heldCapture {
	return &heldCapture{held: make(chan struct{}), released: make(chan struct{})}
}

// Suspend stops the capture and holds the caller.
func (c *heldCapture) Suspend(ctx context.Context) (func(), error) {
	c.once.Do(func() { close(c.held) })
	<-c.released
	return func() {}, nil
}

// release lets the holder of the capture go.
func (c *heldCapture) release() {
	c.onceRel.Do(func() { close(c.released) })
}
