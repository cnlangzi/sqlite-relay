// Package failure keeps the failures of a subsystem that are not over yet.
//
// A failure belongs to a kind: the kind names the operation it belongs to.
// The failure of a kind is over when an operation of that kind worked once:
// the tracker forgets it then. The failures of the other kinds stay.
//
// The tracker remembers the time of the last failure: the time stays when the
// failure is over, so that a caller still sees when the subsystem was in
// trouble.
package failure

import (
	"sync"
	"time"
)

// Entry is a failure that is not over yet.
type Entry struct {
	// Err is the failure itself.
	Err error
	// At is the time the failure happened.
	At time.Time
}

// Tracker remembers the failures of a subsystem that are not over yet.
//
// Every kind holds one failure: a new failure of a kind replaces the old one
// and the failures of the other kinds are not touched.
//
// The tracker is safe for concurrent use.
type Tracker[K comparable] struct {
	mu      sync.Mutex
	entries map[K]Entry
	lastAt  time.Time
}

// Fail remembers the failure of a kind.
//
// The failure of the kind is over then: it is replaced by the new one. A nil
// error does nothing.
func (t *Tracker[K]) Fail(kind K, err error) {
	if err == nil {
		return
	}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = map[K]Entry{}
	}
	t.entries[kind] = Entry{Err: err, At: now}
	t.lastAt = now
}

// Heal forgets the failure of a kind: an operation of that kind worked.
//
// The failures of the other kinds stay: they are not over.
func (t *Tracker[K]) Heal(kind K) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, kind)
}

// Current returns the newest failure that is not over yet.
//
// It reports whether there is one.
func (t *Tracker[K]) Current() (Entry, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var cur Entry
	found := false
	for _, e := range t.entries {
		if !found || e.At.After(cur.At) {
			cur = e
			found = true
		}
	}
	return cur, found
}

// LastAt returns the time of the last failure.
//
// The time of a failure that is over stays: it is the time the subsystem ran
// into trouble the last time. It is zero when the subsystem never failed.
func (t *Tracker[K]) LastAt() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastAt
}
