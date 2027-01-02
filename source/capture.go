package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// captureLoop captures the increments of the primary database.
//
// The loop is woken by the notifications of the driver and by the periodic
// scan. Both are a hint that there is something to capture: the increments
// themselves are always complete, the boundary of an increment is decided by
// the bytes of the log and not by a notification. A notification that is
// merged or lost costs a round, it never costs an increment.
func (p *Peer) captureLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.ScanInterval)
	defer ticker.Stop()
	events := p.drv.Events()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-events:
			if !ok {
				// The driver is closed, the periodic scan is the only
				// wake-up left.
				events = nil
			}
		case <-ticker.C:
		}
		err := p.captureRound(ctx)
		if err == nil {
			// The round worked: the failure of an earlier round is over. The
			// capture stands still while the runtime protects the primary
			// database: a round that returns without an error then says
			// nothing about the capture.
			if p.drv.Capturing() {
				p.heal(sourceCapture)
			}
			continue
		}
		if ctx.Err() != nil {
			return
		}
		p.handleRoundError(ctx, err)
	}
}

// handleRoundError reacts to the error of a capture round.
//
// A stream that the driver could not capture is repaired: the spool starts a
// new stream and the peers get a new baseline. A transaction that does not fit
// into the spool gives the stream up: the log is written back into the
// primary database and the peers get a new baseline.
func (p *Peer) handleRoundError(ctx context.Context, err error) {
	switch {
	case errors.Is(err, spool.ErrTxTooLarge):
		// The transaction does not fit into the spool and it never will: the
		// stream is given up.
		if rerr := p.abandonStream(ctx, err); rerr != nil {
			p.fail(sourceCapture, rerr)
		}
	case errors.Is(err, driver.ErrSnapshotRequired), errors.Is(err, errStreamBroken):
		if rerr := p.breakStream(ctx, err); rerr != nil {
			p.fail(sourceCapture, rerr)
		}
	default:
		p.fail(sourceCapture, err)
	}
}

// captureRound runs one capture round.
//
// The round waits until the capture is not suspended any more. The suspend
// waits for the round that is running to end, so that no increment enters
// the spool while the capture stands still.
func (p *Peer) captureRound(ctx context.Context) error {
	for {
		p.gateMu.Lock()
		if p.suspends > 0 {
			ch := p.resumed
			p.gateMu.Unlock()
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		end := make(chan struct{})
		p.roundEnd = end
		p.gateMu.Unlock()

		err := p.round(ctx)

		p.gateMu.Lock()
		p.roundEnd = nil
		p.gateMu.Unlock()
		close(end)
		return err
	}
}

// round captures the increments of the primary database and writes them
// into the spool.
//
// The order of the round is fixed: the increments are scanned, they are
// appended one by one, the segment is closed, the barrier runs when it is
// due and the durable acknowledgement of the spool is handed to the driver.
// The acknowledgement is only handed over when the increments crossed the
// persistence barrier of the spool: it does not wait for the peers.
//
// A runtime that does not capture holds nothing: the driver is not scanned,
// the spool stays empty and the driver keeps the frames of the log on its
// own.
func (p *Peer) round(ctx context.Context) error {
	if !p.drv.Capturing() {
		return nil
	}
	// The frames of the log that wait for the capture are the frames it did
	// not acknowledge. The round samples them at its start: the watchdog
	// reads the number and it does not wait for the lock of the spool.
	//
	// The sample belongs to the round and not to the tick of the watchdog:
	// the capture takes the frames of the log away and the number of the
	// frames that wait for it is the same in every round of a capture that
	// keeps up.
	p.setBacklog(p.drv.Stats().WALUnackedBytes)
	// The transactions that did not fit into the spool are written first:
	// they are older than the ones a new scan brings.
	if err := p.writePending(ctx); err != nil {
		return err
	}
	full := p.hasPending()

	if !full {
		batch, err := p.drv.Scan(ctx)
		if err != nil {
			return err
		}
		// The stream has to cover the primary database before the increments
		// of a new generation of the log enter it: a stream with a hole
		// looks like a stream that continues.
		if err := p.checkContinuity(); err != nil {
			return err
		}
		rest, err := p.appendTo(ctx, p.transactionsOf(batch.Changes))
		p.setPending(rest, err)
		if err != nil && !errors.Is(err, spool.ErrSpoolFull) {
			return err
		}
		full = len(rest) > 0
	}

	// The segment is closed even when the spool is full: a published
	// segment can be collected after every peer acknowledged it, an open
	// one can not.
	if err := p.sp.Flush(ctx); err != nil {
		return err
	}
	pending, err := p.sp.Pending()
	if err != nil {
		return err
	}
	if pending.Due {
		if err := p.sp.Sync(ctx); err != nil {
			return err
		}
	}
	if full {
		// The spool is full. The capture stands still and the business
		// keeps writing: the increments are captured again as soon as the
		// spool has room again. The frames of the log stay in the log.
		return nil
	}
	ack, err := p.sp.Durable()
	if err != nil {
		return err
	}
	if ack.Seq == 0 {
		// Nothing is durable yet, the driver keeps the frames of the log.
		return nil
	}
	return p.drv.CaptureAck(ctx, toDriverPos(ack.Pos))
}

// setBacklog remembers the number of bytes the log holds that the capture did
// not acknowledge.
//
// The watchdog reads it: the watchdog does not wait for the lock of the spool
// when it judges the pressure of the primary database.
func (p *Peer) setBacklog(bytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.backlog = bytes
}

// backlogBytes returns the number of bytes the log holds that the capture
// did not acknowledge.
//
// The number is the one of the last round of the capture: the watchdog does
// not wait for the lock of the spool, which the collection of the segments
// may hold for a long time.
func (p *Peer) backlogBytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.backlog
}

// captureSuspended reports that the capture stands still on purpose.
//
// The snapshot of a peer and the operator hold the capture: the frames of the
// log that wait for the capture grow while it stands still and the runtime
// does not protect the primary database then.
func (p *Peer) captureSuspended() bool {
	p.gateMu.Lock()
	defer p.gateMu.Unlock()
	return p.suspends > 0
}

// transactionsOf turns the changes of the driver into the transactions of
// the spool.
//
// The changes that the spool holds already are left out: after a restart the
// driver hands out the increments of the whole generation again and the
// spool tells which of them it holds.
func (p *Peer) transactionsOf(changes []driver.Change) []spool.Tx {
	out := make([]spool.Tx, 0, len(changes))
	for _, c := range changes {
		if p.holds(c.Pos) {
			continue
		}
		tx := spool.Tx{
			Pos: spool.Pos{
				Salt1:     c.Pos.Salt1,
				Salt2:     c.Pos.Salt2,
				Frame:     c.Pos.Frame,
				WALOffset: c.Pos.WALOffset,
			},
			CommitPages: c.CommitPages,
		}
		for _, page := range c.Pages {
			tx.Pages = append(tx.Pages, spool.Page{Pgno: page.Pgno, Data: page.Data})
		}
		out = append(out, tx)
	}
	return out
}

// captureTheRest captures the transactions that were committed after the last
// round of the capture.
//
// The stream may only be marked as complete when it holds every transaction
// the driver captured: a transaction that the stream does not hold and that
// the reset of the log destroys is a hole in the stream.
//
// The scan stops when the driver hands out nothing new. A business that keeps
// writing holds the runtime up until the context of the close is done.
func (p *Peer) captureTheRest(ctx context.Context) error {
	for {
		batch, err := p.drv.Scan(ctx)
		if err != nil {
			return err
		}
		if len(batch.Changes) == 0 {
			return nil
		}
		rest, err := p.appendTo(ctx, p.transactionsOf(batch.Changes))
		p.setPending(rest, err)
		if err != nil && !errors.Is(err, spool.ErrSpoolFull) {
			return err
		}
		if len(rest) > 0 {
			// The spool is full: the transactions that did not fit are
			// not in the stream.
			return nil
		}
	}
}

// holds reports whether the spool holds the increment at pos already.
//
// The position of the resume is the position of the last transaction that
// was durable when the runtime started. An increment of the same generation
// that was committed at or before it is in the spool already. An increment
// of another generation is new data.
func (p *Peer) holds(pos driver.Position) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.resumeSet {
		return false
	}
	if p.resumePos.Salt1 != pos.Salt1 || p.resumePos.Salt2 != pos.Salt2 {
		return false
	}
	return pos.Frame <= p.resumePos.Frame
}

// checkContinuity decides whether the stream of the segments still covers the
// primary database.
//
// The decision is made once: the generations that come after are the business
// of the driver, it reports the ones it cannot capture. The stream is broken
// when the primary database is behind the end of the stream, when the log lost
// the frames of the stream and when the log was reset while the runtime was
// down and the marker of the last clean close does not prove that the stream
// was complete then.
func (p *Peer) checkContinuity() error {
	p.mu.Lock()
	checked := p.continuityChecked
	p.mu.Unlock()
	if checked {
		return nil
	}

	ack, err := p.sp.Durable()
	if err != nil {
		return err
	}
	var marker *cleanMarker
	if ack.Seq > 0 {
		marker = readMarker(p.markerPath())
	}
	switch judgeStream(ack, p.drv.Stats().CaptureCursor, marker, p.capturedByThisRun(ack), p.changeCounters) {
	case verdictUnknown:
		return nil
	case verdictContinuous:
		p.setContinuityChecked()
		return nil
	default:
		return fmt.Errorf("%w: the stream does not prove that it covers the primary database", errStreamBroken)
	}
}

// capturedByThisRun reports whether the stream of the segments was captured by
// this run of the runtime.
//
// The stream that the runtime continued from belongs to the run before it: the
// log of the primary database may have been reset while the runtime was down.
func (p *Peer) capturedByThisRun(ack spool.Ack) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.resumeSet {
		// The runtime started with an empty stream.
		return true
	}
	return ack.Seq != p.resumeSeq
}

// changeCounters reads the change counters of the end of the stream and of
// the primary database.
//
// The counters are only read when the decision needs them: the stream and the
// generation of the log have to be known.
//
// A counter of the primary database that cannot be read is unknown: the
// decision then uses the position of the stream in the log. The failure is
// remembered in the statistics of the runtime.
func (p *Peer) changeCounters() (primary, stream changeCounter) {
	value, err := p.drv.ChangeCounter()
	if err != nil {
		p.fail(sourceCapture, err)
		return changeCounter{}, streamChangeCounter(p.sp)
	}
	return changeCounter{value: value, known: true}, streamChangeCounter(p.sp)
}

// setContinuityChecked remembers that the continuity of the stream was
// decided.
func (p *Peer) setContinuityChecked() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.continuityChecked = true
}

// appendTo writes the transactions into the spool.
//
// The transactions that were not written are returned: they are written again
// when the spool has room again, or when the failure that stopped the write
// is gone. The driver does not hand them out a second time, they would be
// lost.
//
// A transaction that does not fit into the spool is given up with the stream
// it belongs to: the transactions that follow it are not written either.
func (p *Peer) appendTo(ctx context.Context, txs []spool.Tx) ([]spool.Tx, error) {
	for i, tx := range txs {
		err := p.sp.Append(ctx, tx)
		if errors.Is(err, spool.ErrSegmentFull) {
			// The segment is full: it is closed and the transaction is
			// written into the next one.
			if ferr := p.sp.Flush(ctx); ferr != nil {
				return txs[i:], ferr
			}
			err = p.sp.Append(ctx, tx)
		}
		if err != nil {
			if errors.Is(err, spool.ErrTxTooLarge) {
				p.setTxTooLarge(spool.TxSize(tx))
			}
			// The transactions that did not fit wait for the room: they are
			// not lost. A transaction that does not fit into the spool at all
			// leaves a hole in the stream: the runtime gives the stream up.
			return txs[i:], err
		}
	}
	return nil, nil
}

// writePending writes the transactions that did not fit into the spool.
//
// The lock of the pending keeps the transactions written once: the capture,
// the collection and the watchdog of the primary database write them.
func (p *Peer) writePending(ctx context.Context) error {
	p.pendingMu.Lock()
	defer p.pendingMu.Unlock()

	p.mu.Lock()
	pending := p.pending
	p.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	rest, err := p.appendTo(ctx, pending)
	p.setPending(rest, err)
	if err != nil && !errors.Is(err, spool.ErrSpoolFull) {
		return err
	}
	return nil
}

// hasPending reports whether transactions wait for the spool.
func (p *Peer) hasPending() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pending) > 0
}

// setPending remembers the transactions that wait for the spool.
//
// The failure of the last write is remembered with its numbers: the operator
// sees how much the spool holds and how much it may hold. A round that was
// cancelled is not a failure of the runtime.
func (p *Peer) setPending(txs []spool.Tx, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pending = txs
	p.spoolFull = errors.Is(err, spool.ErrSpoolFull)
	if p.spoolFull {
		// The spool is full: the watchdog checks the pressure of the primary
		// database at once. It does not wait for the next tick.
		p.wakeWatchdog()
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			p.failures.Fail(sourceSpool, err)
		}
		return
	}
	// The transactions fit into the spool: the failure of the spool is over.
	p.failures.Heal(sourceSpool)
}

// dropPending forgets the transactions that did not fit into the spool.
//
// The transactions belong to a stream that is gone: they are given up with it
// and the failure of the spool stays until a write works again.
func (p *Peer) dropPending() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pending = nil
	p.spoolFull = false
}

// setTxTooLarge remembers the size of the transaction that did not fit into
// the spool.
func (p *Peer) setTxTooLarge(size int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.txTooLargeBytes = size
}

// breakStream ends the stream of the segments.
//
// The stream is broken once: the lock of the abandon keeps the capture and the
// collection from breaking it at the same time.
func (p *Peer) breakStream(ctx context.Context, cause error) error {
	p.abandonMu.Lock()
	defer p.abandonMu.Unlock()
	return p.breakStreamLocked(ctx, cause)
}

// breakStreamLocked ends the stream of the segments.
//
// The stream of the segments is gone: the spool is reset, the epoch is raised
// and the sequence numbers start over. The capture is closed: the stream has
// no baseline and the increments that follow would be covered by the
// baseline that the peers ask for.
//
// The peers need a new baseline. They ask for it when they connect: the
// baseline is produced then and the capture continues after its boundary.
//
// The caller holds the lock of the abandon.
func (p *Peer) breakStreamLocked(ctx context.Context, cause error) error {
	if err := p.resetStream(ctx); err != nil {
		return err
	}
	// The capture is closed: the frames of the log are of no use to anybody
	// until a baseline establishes a new boundary.
	p.drv.StopCapture()

	p.mu.Lock()
	p.snapshotReason = cause.Error()
	p.mu.Unlock()
	return nil
}

// resetStream empties the stream of the segments.
//
// The segments are gone, the epoch is raised and the sequence numbers start
// over. The acknowledgements of the peers belong to the stream that is gone
// and the state of the runtime that belongs to it is cleared.
func (p *Peer) resetStream(ctx context.Context) error {
	if err := p.sp.Reset(ctx, p.resetTarget()); err != nil {
		return err
	}
	p.clearResetTarget()
	// The marker describes a stream that is gone.
	if err := removeMarker(p.markerPath()); err != nil {
		return err
	}

	epoch := p.sp.Epoch()
	p.mu.Lock()
	p.snapshotRequired = true
	// The acknowledgements of the peers belong to the stream that is gone.
	p.threshold = 0
	p.ackSeq = map[string]uint64{}
	p.released = map[string]releasedPeer{}
	// The collected segments belong to the stream that is gone as well.
	p.collectedEpoch = epoch
	p.collectedBytes = 0
	p.collectedSeqEnd = 0
	// The position the runtime continued from belongs to the stream that is
	// gone.
	p.resumeSet = false
	p.continuityChecked = false
	p.mu.Unlock()
	return nil
}

// resetTarget returns the epoch the stream of the segments is raised to.
//
// The target is fixed when the stream is given up: a retry of the reset does
// not raise the epoch a second time.
func (p *Peer) resetTarget() uint64 {
	p.mu.Lock()
	target := p.resetEpoch
	p.mu.Unlock()
	if target != 0 {
		return target
	}
	// The stream is given up for the first time: the epoch above the one that
	// is alive is the target of the reset.
	target = p.sp.Epoch() + 1
	p.mu.Lock()
	if p.resetEpoch == 0 {
		p.resetEpoch = target
	} else {
		target = p.resetEpoch
	}
	p.mu.Unlock()
	return target
}

// clearResetTarget forgets the epoch of the stream that was given up. The
// stream that is given up next is raised to the epoch above the one that is
// alive.
func (p *Peer) clearResetTarget() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resetEpoch = 0
}

// abandonStream gives up the stream of the segments.
//
// The capture stands still while the stream is given up: no increment enters
// the spool while the log is written back and the stream is reset.
//
// The write-ahead log is written back into the primary database before the
// stream is broken: the baseline of the new stream holds the frames that were
// in the log. The peers need a new baseline: they find the gap when they come
// back and they take a snapshot of the primary database.
//
// The stream of the segments is not broken when the log could not be written
// back: the log stays as big as it is and a new baseline does not make it
// smaller. The peers would take a baseline for nothing. The collection tries
// again later.
//
// The stream of a transaction that did not fit into the spool has a hole: it
// is broken in any case, or the peers would never get the frames of the
// transaction.
//
// The transactions that did not fit into the spool belong to the stream that
// is gone: they are given up with it.
func (p *Peer) abandonStream(ctx context.Context, cause error) error {
	p.abandonMu.Lock()
	defer p.abandonMu.Unlock()
	return p.giveUpStream(ctx, cause)
}

// giveUpStream writes the log back and breaks the stream.
//
// The capture stands still: the caller suspends it. The stream is given up
// once: the callers hold the lock of the abandon.
func (p *Peer) giveUpStream(ctx context.Context, cause error) error {
	// The capture stands still: no increment enters the spool while the
	// stream is reset and the log is written back.
	resume, err := p.Suspend(ctx)
	if err != nil {
		return err
	}
	defer resume()

	// The log is written back into the primary database.
	abandonErr := p.drv.Abandon(ctx)
	if abandonErr != nil && !errors.Is(cause, spool.ErrTxTooLarge) {
		// The log stays as big as it is: the stream is not broken and the
		// collection tries again later.
		return abandonErr
	}

	// The stream of the segments is gone: the spool is reset, the epoch is
	// raised and the peers get a new baseline.
	if err := p.breakStreamLocked(ctx, cause); err != nil {
		return err
	}

	// The transactions that did not fit into the spool belong to the stream
	// that is gone.
	p.dropPending()

	p.mu.Lock()
	p.abandons++
	p.mu.Unlock()
	return abandonErr
}

// moveCapture writes the transactions that did not fit into the spool.
//
// It reports whether the capture moves: the transactions fit into the spool
// now and the space of the log is given back by itself. The capture stands
// still while the decision is made.
func (p *Peer) moveCapture(ctx context.Context) (bool, error) {
	resume, err := p.Suspend(ctx)
	if err != nil {
		return false, err
	}
	defer resume()

	if err := p.writePending(ctx); err != nil {
		return false, err
	}
	return !p.hasPending(), nil
}

// giveUpTheStreamThatDoesNotFit gives the stream of the segments up when a
// transaction does not fit into the spool.
//
// A transaction that does not fit into the spool never fits into it: the
// stream would have a hole and the peers would never get the frames of the
// transaction. The runtime writes the log back and the peers get a new
// baseline.
//
// The pressure of the write-ahead log is not a reason to give the stream up:
// the watchdog of the primary database protects it without writing the log
// back and without stopping the business.
func (p *Peer) giveUpTheStreamThatDoesNotFit(ctx context.Context) error {
	if !p.hasPending() {
		return nil
	}

	p.abandonMu.Lock()
	defer p.abandonMu.Unlock()

	// The capture stands still: no increment enters the spool while the
	// stream is given up.
	resume, err := p.Suspend(ctx)
	if err != nil {
		return err
	}
	defer resume()

	if err := p.writePending(ctx); err != nil {
		if !errors.Is(err, spool.ErrTxTooLarge) {
			// The spool refused the transactions for a while: they are
			// written again later.
			return err
		}
		// The transaction does not fit into the spool and it never will: the
		// stream is given up.
		return p.giveUpStream(ctx, err)
	}
	return nil
}
