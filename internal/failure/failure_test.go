package failure

import (
	"errors"
	"testing"
	"time"
)

// The kinds of the failures of the test.
type kind int

const (
	// capture is the kind of the failures of the capture of the increments.
	capture kind = iota
	// snapshot is the kind of the failures of the snapshots.
	snapshot
)

// TestTheFailureOfAKindIsOverWhenItWorks checks that a failure is forgotten
// when an operation of its kind worked.
func TestTheFailureOfAKindIsOverWhenItWorks(t *testing.T) {
	var tr Tracker[kind]
	tr.Fail(capture, errors.New("the spool is full"))
	if _, ok := tr.Current(); !ok {
		t.Fatal("the tracker forgot the failure of the capture")
	}
	tr.Heal(capture)
	if _, ok := tr.Current(); ok {
		t.Error("the tracker holds the failure of a capture that worked")
	}
}

// TestTheFailureOfAKindStaysWhenAnotherKindWorks checks that the failure of a
// kind is not ended by the success of another kind.
func TestTheFailureOfAKindStaysWhenAnotherKindWorks(t *testing.T) {
	var tr Tracker[kind]
	tr.Fail(snapshot, errors.New("the snapshot did not come out"))
	tr.Fail(capture, errors.New("the spool is full"))
	tr.Heal(capture)
	entry, ok := tr.Current()
	if !ok {
		t.Fatal("the tracker forgot the failure of the snapshot")
	}
	if entry.Err.Error() != "the snapshot did not come out" {
		t.Errorf("the tracker holds %q, want the failure of the snapshot", entry.Err)
	}
}

// TestTheNewestFailureIsReported checks that the tracker reports the failure
// that happened last.
func TestTheNewestFailureIsReported(t *testing.T) {
	var tr Tracker[kind]
	tr.Fail(capture, errors.New("the spool is full"))
	time.Sleep(time.Millisecond)
	tr.Fail(snapshot, errors.New("the snapshot did not come out"))
	entry, ok := tr.Current()
	if !ok {
		t.Fatal("the tracker forgot the failures")
	}
	if entry.Err.Error() != "the snapshot did not come out" {
		t.Errorf("the tracker holds %q, want the failure that happened last", entry.Err)
	}
}

// TestTheFailureOfAKindIsReplaced checks that a new failure of a kind
// replaces the old one.
func TestTheFailureOfAKindIsReplaced(t *testing.T) {
	var tr Tracker[kind]
	tr.Fail(capture, errors.New("the spool is full"))
	tr.Fail(capture, errors.New("the segment is broken"))
	entry, ok := tr.Current()
	if !ok {
		t.Fatal("the tracker forgot the failure of the capture")
	}
	if entry.Err.Error() != "the segment is broken" {
		t.Errorf("the tracker holds %q, want the failure that came last", entry.Err)
	}
}

// TestTheTimeOfTheLastFailureStays checks that the time of a failure is kept
// when the failure is over.
func TestTheTimeOfTheLastFailureStays(t *testing.T) {
	var tr Tracker[kind]
	if !tr.LastAt().IsZero() {
		t.Errorf("the tracker holds the time %v of a failure that never happened", tr.LastAt())
	}
	tr.Fail(capture, errors.New("the spool is full"))
	at := tr.LastAt()
	if at.IsZero() {
		t.Fatal("the tracker does not hold the time of the failure")
	}
	tr.Heal(capture)
	if !tr.LastAt().Equal(at) {
		t.Errorf("the tracker holds the time %v, want %v", tr.LastAt(), at)
	}
}

// TestTheFailureOfNothingIsNotAFailure checks that a nil error is no failure.
func TestTheFailureOfNothingIsNotAFailure(t *testing.T) {
	var tr Tracker[kind]
	tr.Fail(capture, nil)
	if _, ok := tr.Current(); ok {
		t.Error("the tracker holds a failure that is not one")
	}
	if !tr.LastAt().IsZero() {
		t.Errorf("the tracker holds the time %v of a failure that never happened", tr.LastAt())
	}
}
