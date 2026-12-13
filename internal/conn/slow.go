package conn

import "time"

// SlowEvent is a statement of the business that ended.
//
// The event holds the text of the statement and not the arguments that were
// bound to it: the arguments hold the data of the business. A literal that
// the caller wrote into the statement is part of the text.
type SlowEvent struct {
	// Pool is the pool the statement ran on: "write" or "read".
	Pool string
	// Kind is what the statement did: "exec", "query" or "commit".
	Kind string
	// SQL is the text of the statement.
	SQL string
	// Duration is the time the statement took.
	Duration time.Duration
	// Err is the error of the statement. It is nil when the statement
	// succeeded.
	Err error
}

// SlowObserver is called when a statement of a connection ends.
//
// The observer runs on the path of the business: it must not block and it
// must not panic.
type SlowObserver func(SlowEvent)

// The kinds of the statements the observer sees.
const (
	kindExec   = "exec"
	kindQuery  = "query"
	kindCommit = "commit"
)

// The pools the statements of the business run on.
const (
	poolWrite = "write"
	poolRead  = "read"
)
