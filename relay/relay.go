// Package relay holds the parts that the roles of a relay share.
//
// A relay pushes the increments of a stream from a primary database to the
// ends that hold a copy of it. Every role of a relay dials the source,
// applies the transactions of the stream and installs the snapshot that
// establishes its baseline.
//
// The package holds the wiring of the protocol, the installation of the
// baseline, the state file and the handling of a stream that is not
// continuous any more. The roles keep the applier that writes the
// transactions into their database and the lifecycle of their own.
package relay

import (
	"context"
	"errors"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// Runner connects a relay to the source of a deployment.
//
// The runner dials the source, applies the segments it pushes and opens the
// connection again when it breaks. A stream that is not continuous any more
// does not end the run: the relay asks for a new baseline and it opens the
// connection again.
type Runner struct {
	proto *protocol.Peer

	// onResync is called when the stream of the source is not continuous any
	// more. The relay asks for a new baseline when it is called.
	onResync func(error)

	// min and max bound the delay between two connection attempts.
	min time.Duration
	max time.Duration
}

// NewRunner returns the runner of a relay.
//
// The sink applies the transactions of the stream. The runner asks the
// source for a new baseline when onResync is called.
func NewRunner(cfg protocol.Config, sink protocol.SegmentSink, onResync func(error)) (*Runner, error) {
	proto, err := protocol.NewPeer(cfg, sink)
	if err != nil {
		return nil, err
	}
	min := cfg.BackoffMin
	if min <= 0 {
		min = time.Second
	}
	max := cfg.BackoffMax
	if max < min {
		max = min
	}
	return &Runner{proto: proto, onResync: onResync, min: min, max: max}, nil
}

// Run dials the source and applies the increments it pushes.
//
// The run ends when the context is done.
func (r *Runner) Run(ctx context.Context, addr string) error {
	attempt := 0
	for {
		err := r.proto.Run(ctx, addr)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, protocol.ErrResyncRequired) {
			if r.onResync != nil {
				r.onResync(err)
			}
			// The connection is opened again after a delay: the stream of
			// the source may not be continuous yet.
			if err := sleep(ctx, r.backoff(attempt)); err != nil {
				return err
			}
			attempt++
			continue
		}
		return err
	}
}

// Pause asks the source to stop pushing segments.
func (r *Runner) Pause(ctx context.Context, appliedSeq uint64) error {
	return r.proto.Pause(ctx, appliedSeq)
}

// Resume tells the source to push segments again.
func (r *Runner) Resume(ctx context.Context, appliedSeq uint64) error {
	return r.proto.Resume(ctx, appliedSeq)
}

// Epoch returns the generation of the stream the source is part of.
func (r *Runner) Epoch() uint64 {
	return r.proto.Epoch()
}

// LastAck returns the time of the last acknowledgement the relay sent.
func (r *Runner) LastAck() time.Time {
	return r.proto.LastAck()
}

// Connected reports whether the relay is on the line with the source.
func (r *Runner) Connected() bool {
	return r.proto.Connected()
}

// Attempts returns the number of the connections the relay opened.
func (r *Runner) Attempts() uint64 {
	return r.proto.Attempts()
}

// SnapshotProgress returns the progress of the snapshot download of the
// relay.
func (r *Runner) SnapshotProgress() protocol.SnapshotProgress {
	return r.proto.SnapshotProgress()
}

// CorruptSegments returns the number of the segments that did not hold what
// they said.
func (r *Runner) CorruptSegments() uint64 {
	return r.proto.CorruptSegments()
}

// LastError returns the failure of the connection that is not over yet.
//
// It is nil while the relay has no such failure.
func (r *Runner) LastError() error {
	return r.proto.LastError()
}

// LastErrorAt returns the time of the last failure of the connection.
//
// The time stays when the failure is over.
func (r *Runner) LastErrorAt() time.Time {
	return r.proto.LastErrorAt()
}

// backoff returns the delay before the next connection attempt.
//
// The delay grows with every attempt and stops at the maximum of the
// configuration: a stream that is broken is not hammered with connections.
func (r *Runner) backoff(attempt int) time.Duration {
	d := r.min
	for i := 0; i < attempt && d < r.max; i++ {
		d *= 2
	}
	if d > r.max {
		d = r.max
	}
	return d
}

// sleep waits for the duration or until the context is done.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
