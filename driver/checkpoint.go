package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/wal"
)

// readPin keeps a read transaction open on a dedicated connection.
//
// The read mark the pin occupies truncates the frame a checkpoint may write
// back into the database file. The mark is the number of frames the WAL held
// when the pin took its snapshot. The driver reads the frame count once more
// after the snapshot, which makes the recorded mark an upper bound of the
// mark the pin really took.
type readPin struct {
	tx   *sql.Tx
	mark uint64
}

// acquirePin starts a read transaction that holds the checkpoint back.
func (d *Driver) acquirePin(ctx context.Context) (*readPin, error) {
	tx, err := d.pinConn.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("driver: start read pin: %w", err)
	}
	// The read has to touch the database, otherwise the connection does not
	// take a read mark at all.
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema").Scan(&n); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("driver: take read mark: %w", err)
	}
	log, _, err := d.walFrames(ctx)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if log < 0 {
		_ = tx.Rollback()
		return nil, fmt.Errorf("driver: SQLite could not report the frame count of the WAL")
	}
	return &readPin{tx: tx, mark: uint64(log)}, nil
}

// release gives the read mark back.
func (p *readPin) release() {
	if p == nil {
		return
	}
	_ = p.tx.Rollback()
}

// runCheckpoint runs a passive checkpoint.
//
// The backfill of a checkpoint may never pass the acknowledged position. As
// long as that holds, SQLite cannot reset the WAL and overwrite frames the
// consumer has not persisted yet.
//
// The checkpoint is bounded by the read mark of the pin. The pin is only
// released once the captured increments have been acknowledged up to its
// mark, so the backfill stays behind the acknowledged position.
//
// A driver that does not capture does not wait for anybody: nobody
// acknowledges the capture while it is closed and the frames of the log have
// to go back into the database file.
func (d *Driver) runCheckpoint(ctx context.Context) (CheckpointStats, error) {
	d.ckptMu.Lock()
	defer d.ckptMu.Unlock()

	if !d.Capturing() {
		d.releasePin()
		st, err := d.checkpoint(ctx, "PASSIVE")
		d.setCheckpointStats(st)
		return st, err
	}

	if d.pin == nil || d.pin.mark == 0 {
		// A pin taken on an empty log does not hold a read mark of the
		// frames that arrive afterwards. An empty log does not need a pin.
		log, _, err := d.walFrames(ctx)
		if err != nil {
			return d.checkpointStats(), err
		}
		if log <= 0 {
			d.releasePin()
			return d.checkpointStats(), nil
		}
		d.releasePin()
		pin, err := d.acquirePin(ctx)
		if err != nil {
			return d.checkpointStats(), err
		}
		d.pin = pin
	}
	if d.pin.mark == 0 || d.ackFrames() < d.pin.mark {
		// The consumer has not acknowledged the frames the pin holds back
		// yet. Writing them back would take the WAL ahead of the consumer.
		return d.checkpointStats(), nil
	}

	st, err := d.checkpoint(ctx, "PASSIVE")
	if err != nil {
		d.setCheckpointStats(st)
		return st, err
	}
	// The mark of the pin has been consumed. Releasing it lets the next
	// round take a pin with a higher mark, so that the backfill keeps up
	// with the consumer.
	d.releasePin()
	d.setCheckpointStats(st)
	return st, nil
}

// ckptAttempt is the state of the WAL when the write-path checkpoint tried
// the last time.
//
// The numbers are the frames the WAL held and the frames SQLite had written
// back into the database file. The backfill moves when the frames of the log
// are written back, and it starts over when the log does. The log grows
// while the writer keeps going.
type ckptAttempt struct {
	// log is the number of frames the WAL held.
	log int
	// backfill is the number of frames SQLite had written back into the
	// database file.
	backfill int
	// set reports that the write-path checkpoint tried.
	set bool
}

// CheckpointAfterCommit writes the acknowledged frames of the WAL back
// after a commit of the writer.
//
// The writer is idle: no new frame arrives while the checkpoint runs. The
// driver waits until the consumer has acknowledged the frames of the WAL,
// at most a few milliseconds, and skips the checkpoint when the
// acknowledgement does not come. After a wait that timed out, later
// commits skip the wait until the acknowledgement moves. The wait runs on
// the writer, the reads of the business are not held back.
//
// The live frames of the WAL have to reach the checkpoint threshold. A
// reader that holds a read mark makes the checkpoint partial: the driver
// does not retry and does not hold the readers, a later commit tries again
// when the conditions allow it.
//
// The checkpoint only runs when it has work to do. The frames of the log
// that are not in the database file yet are the work. A reader that holds
// the log keeps the checkpoint from writing anything back, and every commit
// that waits for the acknowledgement of the consumer pays for nothing.
//
// The frames the consumer acknowledged are written back by the checkpoint
// the driver runs on its own: it moves the backfill, and the write path
// tries again then.
func (d *Driver) CheckpointAfterCommit(ctx context.Context) {
	if err := d.fatal(); err != nil {
		return
	}
	log, backfill, err := d.walFrames(ctx)
	if err != nil || log < 0 || backfill < 0 {
		return
	}
	if int64(log)*int64(d.pageSize) < defaultCheckpointBytes {
		// The WAL may have started over: the frames of the last try are
		// gone with the generation they belonged to.
		d.clearCkptAttempt(log)
		return
	}
	if backfill >= log {
		// The frames of the log are in the database file: the next write
		// starts a new generation of the log. There is nothing to write
		// back.
		return
	}
	if !d.writePathDue(log, backfill) {
		return
	}

	if d.Capturing() {
		if d.checkpointAckWaitNeeded() {
			if err := d.waitForAck(ctx, uint64(log), time.Now().Add(defaultCheckpointWait), 200*time.Microsecond); err != nil {
				if errors.Is(err, errAckTimeout) {
					d.noteCheckpointAckMiss()
				}
				d.noteCkptAttempt(log, backfill)
				return
			}
			d.clearCheckpointAckMiss()
		} else if d.ackFrames() < uint64(log) {
			d.noteCkptAttempt(log, backfill)
			return
		}
	}

	d.ckptMu.Lock()
	defer d.ckptMu.Unlock()
	// The pin holds a read mark: it would keep the checkpoint from writing
	// back the frames the consumer just acknowledged.
	d.releasePin()
	st, err := d.checkpoint(ctx, "PASSIVE")
	d.setCheckpointStats(st)
	if err != nil {
		d.fail(driverCheckpoint, err)
		d.noteCkptAttempt(log, backfill)
		return
	}
	d.noteCkptAttempt(st.LogFrames, st.Checkpointed)
}

// writePathDue reports whether the write-path checkpoint has work to do.
//
// The frames of the log that are not in the database file yet are the work.
// The try comes due when the backfill moved: the frames of the log were
// written back or the log started over. It comes due as well when the log
// grew by another checkpoint threshold: the growth of the log stays within
// one threshold between two tries.
//
// The acknowledgement of the consumer is not a reason to try: the frames it
// covers are written back by the checkpoint the driver runs on its own, and
// that checkpoint moves the backfill.
func (d *Driver) writePathDue(log, backfill int) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	prev := d.ckptAttempt
	switch {
	case !prev.set:
		// The first try has no baseline.
		return true
	case log < prev.log:
		// The log started over: the frames of the last try are gone.
		return true
	case backfill != prev.backfill:
		// The frames of the log were written back or the log started over.
		return true
	}
	// The log grew by another threshold: the growth of the log stays within
	// one threshold between two tries.
	return int64(log-prev.log)*int64(d.pageSize) >= defaultCheckpointBytes
}

// noteCkptAttempt remembers the state of the WAL for the next try.
func (d *Driver) noteCkptAttempt(log, backfill int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ckptAttempt = ckptAttempt{log: log, backfill: backfill, set: true}
}

// clearCkptAttempt forgets the baseline of the write-path checkpoint.
//
// The baseline belongs to the generation of the log the last try saw. A log
// that holds fewer frames than the baseline started over: the frames of the
// last try are gone, and the next try has no baseline.
func (d *Driver) clearCkptAttempt(log int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ckptAttempt.set && log < d.ckptAttempt.log {
		d.ckptAttempt = ckptAttempt{}
	}
}

// checkpoint runs a checkpoint of the given mode on the control connection.
//
// The control connection must not be inside a transaction, otherwise the
// pragma cannot run.
func (d *Driver) checkpoint(ctx context.Context, mode string) (CheckpointStats, error) {
	// The lock keeps the observation of the backfill count and the update
	// of the fence apart. Without it a reader could see the backfill count
	// of the running checkpoint and take it for a checkpoint of an
	// unmanaged connection.
	d.fenceMu.Lock()
	defer d.fenceMu.Unlock()

	var busy, log, ckpt int
	err := d.ctlConn.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint("+mode+")").Scan(&busy, &log, &ckpt)
	st := CheckpointStats{
		Mode:         mode,
		Busy:         busy != 0,
		LogFrames:    log,
		Checkpointed: ckpt,
		At:           time.Now(),
	}
	if err != nil {
		st.LastError = err.Error()
		return st, fmt.Errorf("driver: wal_checkpoint(%s): %w", mode, err)
	}
	// The checkpoint ran: the failure of an earlier checkpoint is over.
	d.heal(driverCheckpoint)
	// The frames the checkpoint wrote back are the frames the driver is
	// responsible for. Anything beyond that came from a connection the
	// driver does not know about.
	d.noteBackfill(ckpt)
	d.noteWALState(log, ckpt)
	return st, nil
}

// walFrames reports the number of frames the WAL holds and the number of
// frames SQLite has written back into the database file.
//
// The pragma does not change anything, it only reads the state of the
// wal-index. It reports a negative count when it could not read that state,
// which happens while another connection holds the lock the pragma needs.
func (d *Driver) walFrames(ctx context.Context) (log, ckpt int, err error) {
	d.fenceMu.Lock()
	defer d.fenceMu.Unlock()

	log, ckpt, err = d.walStateLocked(ctx)
	if err != nil {
		return 0, 0, err
	}
	// There is nothing to compare when the pragma could not read the state.
	if ckpt >= 0 {
		if err := d.checkBackfill(ckpt); err != nil {
			return log, ckpt, err
		}
	}
	return log, ckpt, nil
}

// walStateLocked reads the frame counts of the write-ahead log.
//
// The caller holds the lock of the fence.
//
// The counts are remembered: the statistics of the driver read them out of
// the cache instead of reading the disk.
func (d *Driver) walStateLocked(ctx context.Context) (log, ckpt int, err error) {
	var busy int
	err = d.ctlConn.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(NOOP)").Scan(&busy, &log, &ckpt)
	if err != nil {
		return 0, 0, fmt.Errorf("driver: read wal state: %w", err)
	}
	d.noteWALState(log, ckpt)
	return log, ckpt, nil
}

// walState reads the frame counts of the write-ahead log.
//
// The fence of the backfill is not checked: a driver that is fatal still has
// to know how big the log is.
func (d *Driver) walState(ctx context.Context) (log, ckpt int, err error) {
	d.fenceMu.Lock()
	defer d.fenceMu.Unlock()
	return d.walStateLocked(ctx)
}

// walBytes returns the number of bytes the frames of the write-ahead log
// hold.
//
// The frames of the generation that is alive are the active ones: the file
// keeps the frames of the generations that are gone and it does not shrink
// when the frames are written back. The size of the file is not the measure
// either: it is the high water mark of the log.
func (d *Driver) walBytes(ctx context.Context) (int64, error) {
	log, _, err := d.walState(ctx)
	if err != nil {
		return 0, err
	}
	if log < 0 {
		return 0, fmt.Errorf("driver: SQLite could not report the state of the WAL")
	}
	return int64(log) * int64(d.pageSize), nil
}

// walFrameCount returns the number of frames the WAL holds.
func (d *Driver) walFrameCount(ctx context.Context) (int, error) {
	log, _, err := d.walFrames(ctx)
	if err != nil {
		return 0, err
	}
	if log < 0 {
		return 0, fmt.Errorf("driver: SQLite could not report the frame count of the WAL")
	}
	return log, nil
}

// frameCount returns the number of frames the WAL holds.
//
// A forced reclaim reads the count without the fence of the backfill: a
// driver that is fatal gives the space of the log back all the same.
func (d *Driver) frameCount(ctx context.Context, force bool) (int, error) {
	if !force {
		return d.walFrameCount(ctx)
	}
	log, _, err := d.walState(ctx)
	if err != nil {
		return 0, err
	}
	if log < 0 {
		return 0, fmt.Errorf("driver: SQLite could not report the frame count of the WAL")
	}
	return log, nil
}

// checkBackfill verifies that nobody checkpointed the database behind the
// back of the driver.
//
// The driver is the only component that may run a checkpoint. If the number
// of frames SQLite wrote back into the database file grows without the
// driver asking for it, some other connection checkpointed the database and
// the captured increments can no longer be trusted.
func (d *Driver) checkBackfill(observed int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.fenceSeen {
		// The first observation is the baseline. A database that was
		// checkpointed before the driver took it over already holds
		// written back frames.
		d.fenceSeen = true
		d.backfillFence = observed
		return nil
	}
	if observed < d.backfillFence {
		// The WAL was reset, the backfill count starts over.
		d.backfillFence = observed
		return nil
	}
	if observed > d.backfillFence {
		err := fmt.Errorf("driver: nBackfill advanced to %d without the driver running a checkpoint, an unmanaged connection checkpointed the database", observed)
		// The captured increments can no longer be trusted: the frames
		// behind the acknowledged position may have been written back.
		d.fatalErr = err
		return err
	}
	return nil
}

// noteBackfill records the frames the driver itself wrote back.
func (d *Driver) noteBackfill(frames int) {
	if frames < 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.fenceSeen || frames > d.backfillFence {
		d.fenceSeen = true
		d.backfillFence = frames
	}
}

// reclaimResult describes what a reclaim attempt did.
type reclaimResult struct {
	// Done reports whether the WAL space was reclaimed.
	Done bool
	// Reason explains why the reclaim did not happen.
	Reason string
	// Stall is the time the business writes were blocked.
	Stall time.Duration
	// Frames is the number of frames that were written back.
	Frames int
	// Truncated reports whether the WAL file was shrunk.
	Truncated bool
	// skipped reports that a snapshot held the log: the attempt took no
	// write lock and it did not wait for the consumer. The next attempt may
	// run on the next round.
	skipped bool
}

// reclaim gives the WAL space back to SQLite.
//
// The sequence is:
//
//  1. Wait until the consumer has acknowledged every frame of the WAL. This
//     happens without the write lock, so the business writers are not held
//     back while the consumer catches up.
//  2. Take the write lock, which freezes the frame count and blocks the
//     business writers. The readers keep running: a reader that holds a
//     read mark keeps the checkpoint from writing the whole log back.
//  3. Wait until the consumer has acknowledged the frames of the frozen
//     WAL.
//  4. Write the whole WAL back into the database file.
//  5. Give the write lock back.
//
// SQLite resets the WAL on the next write, which reuses the space of the
// WAL file. The wait in step 3 is bounded by the busy timeout of the
// connections: a business writer has to wait for the write lock, and it may
// not fail because of the reclaim.
//
// The wait in step 1 is bounded by ReclaimTimeout: if the consumer does not
// catch up, the reclaim is given up and the WAL keeps growing until it does.
//
// A forced reclaim does not wait for the acknowledgement of the consumer: it
// skips the waits of step 1 and step 3. The frames that the consumer did
// not acknowledge are lost and the consumer needs a new baseline. A driver
// writes them back when no consumer holds them: the frames of the log are of
// use to a consumer that takes them from the driver.
//
// A reader that holds the log makes the checkpoint busy: the reclaim
// returns Done=false and the next attempt waits for the reclaim interval.
//
// A snapshot that holds a read mark of the log keeps the reclaim from
// running at all: the checkpoint cannot write the whole log back while the
// mark is there.
func (d *Driver) reclaim(ctx context.Context, force bool) (reclaimResult, error) {
	start := time.Now()

	// A snapshot holds the log: the reclaim does not run. The write lock
	// would stop the business writers and the checkpoint could not write
	// the whole log back all the same.
	//
	// The check comes before the wait for the acknowledgement: a long copy
	// holds the tick up for the whole timeout of the wait.
	if d.snapshotHoldsLog() {
		return reclaimResult{Reason: "a snapshot holds the write-ahead log", skipped: true}, nil
	}

	// The frames the consumer has to acknowledge before the WAL can be
	// written back. The business writers run while the consumer catches up.
	log, err := d.frameCount(ctx, force)
	if err != nil {
		return reclaimResult{Reason: "the frame count could not be read"}, err
	}
	if !force {
		// The wait for the acknowledgement does not hold the checkpoint
		// manager: the manager gives the space of the log back while the
		// consumer catches up.
		if err := d.waitForAck(ctx, uint64(log), time.Now().Add(d.cfg.ReclaimTimeout), 10*time.Millisecond); err != nil {
			res := reclaimResult{
				Reason: fmt.Sprintf("the consumer acknowledged %d of %d frames in time", d.ackFrames(), log),
				Stall:  time.Since(start),
			}
			if errors.Is(err, errAckTimeout) {
				return res, nil
			}
			return res, err
		}
	}

	d.ckptMu.Lock()
	defer d.ckptMu.Unlock()

	// A snapshot took its mark while the reclaim waited for the
	// acknowledgement.
	if d.snapshotHoldsLog() {
		return reclaimResult{Reason: "a snapshot holds the write-ahead log", skipped: true}, nil
	}

	// SQLite does not let a truncate run while the write lock is held. The
	// business is held across the unlock and the shrink: a write that runs
	// in between restarts the WAL, and a truncate of that generation drops
	// frames the consumer has not captured.
	truncate := d.cfg.TruncateOnReclaim
	if truncate {
		release, err := d.holdTruncate(ctx)
		if err != nil {
			truncate = false
		} else {
			defer release()
		}
	}

	if _, err := d.sealConn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return reclaimResult{Reason: "the write lock could not be taken"}, fmt.Errorf("driver: seal: %w", err)
	}
	d.reclaimWriteLocks.Add(1)
	sealed := true
	defer func() {
		if sealed {
			_, _ = d.sealConn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()

	// The frame count is frozen now that the write lock is held. A
	// transaction that was committed in between has to be acknowledged as
	// well.
	log, err = d.frameCount(ctx, force)
	if err != nil {
		return reclaimResult{Reason: "the frame count could not be read", Stall: time.Since(start)}, err
	}
	// A forced reclaim writes the frames back that the consumer did not
	// acknowledge: they are lost. The driver counts them while the write
	// lock holds the generation in place, before the reclaim writes them
	// back, so that it can report the ones it did not capture.
	if force {
		d.noteReclaimBoundary(log)
	}
	if !force {
		if err := d.waitForAck(ctx, uint64(log), time.Now().Add(d.stallBudget()), time.Millisecond); err != nil {
			res := reclaimResult{
				Reason: fmt.Sprintf("the consumer acknowledged %d of %d frames in time", d.ackFrames(), log),
				Stall:  time.Since(start),
			}
			if errors.Is(err, errAckTimeout) {
				return res, nil
			}
			return res, err
		}
	}

	// The pin holds the checkpoint back, and the pin would keep the frames
	// from being written back that the consumer just acknowledged.
	d.releasePin()

	st, err := d.checkpoint(ctx, "PASSIVE")
	if err != nil {
		return reclaimResult{Reason: "the checkpoint failed", Stall: time.Since(start)}, err
	}

	// The generation is frozen while the write lock is held. The truncate
	// that follows the unlock may only shrink this generation: the next
	// write can restart the WAL and a truncate would drop those frames.
	var salt1, salt2 uint32
	if hdr, err := wal.ReadHeader(d.walPath); err == nil {
		salt1, salt2 = hdr.Salt1, hdr.Salt2
	}

	// Give the write lock back. The next write resets the WAL and reuses
	// its space.
	if _, err := d.sealConn.ExecContext(ctx, "ROLLBACK"); err != nil {
		return reclaimResult{Reason: "the write lock could not be released", Stall: time.Since(start)}, fmt.Errorf("driver: unseal: %w", err)
	}
	sealed = false

	res := reclaimResult{Done: !st.Busy && st.Checkpointed >= st.LogFrames, Stall: time.Since(start), Frames: st.Checkpointed}
	if !res.Done {
		res.Reason = "the checkpoint could not write the whole WAL back"
	}

	if truncate {
		truncated, err := d.truncate(ctx, uint64(log), salt1, salt2)
		if err != nil {
			res.Reason = err.Error()
		}
		res.Truncated = truncated
	}
	return res, nil
}

// snapshotHoldsLog reports whether a snapshot holds a read mark of the log.
//
// A snapshot holds the log while it copies the database file: a checkpoint
// cannot write the frames behind the mark back into the database file. The
// reclaim would take the write lock and stop the business writers for
// nothing.
func (d *Driver) snapshotHoldsLog() bool {
	return d.marks.Load() > 0
}

// Abandon writes the whole write-ahead log back into the database file.
//
// The consumer gave up on the increments of the log: they are in the database
// file now and the stream of the segments starts over. The driver forgets the
// acknowledged position.
//
// The frames of the log are written back without an acknowledgement: the
// consumer is the one that gives them up. The driver does not report them as
// lost, the consumer knows that the stream of the segments is gone.
//
// The log is shrunk as well. A reader that holds the log keeps the file: the
// frames are in the database file and the space of the log is reused. The
// capture continues in the new generation of the log when the log was
// shrunk, and in the generation the log is in when it was not.
//
// The reclaim waits for the consumer to acknowledge the frames of the log
// before it holds the business. The abandon does not wait: the consumer is
// the one that gives the frames up.
//
// The business is held for the whole backfill of the log. The stall is
// proportional to the size of the log: a log that grew past a limit is a
// big log and the business waits while it is written back.
func (d *Driver) Abandon(ctx context.Context) error {
	if err := d.fatal(); err != nil {
		return err
	}

	d.ckptMu.Lock()
	defer d.ckptMu.Unlock()

	// A snapshot holds a read mark of the log: the shrink of the log waits
	// for it and the business would stand still while it waits.
	if d.snapshotHoldsLog() {
		return errors.New("driver: a snapshot holds the write-ahead log")
	}

	start := time.Now()

	// The business is held and the write lock is taken: the frame count of
	// the log is frozen while the log is written back.
	release, err := d.holdBusiness(ctx)
	if err != nil {
		return fmt.Errorf("driver: hold the business: %w", err)
	}
	defer release()

	if _, err := d.sealConn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("driver: seal: %w", err)
	}
	sealed := true
	defer func() {
		if sealed {
			_, _ = d.sealConn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()

	// The pin holds the checkpoint back.
	d.releasePin()

	st, err := d.checkpoint(ctx, "PASSIVE")
	if err != nil {
		return err
	}

	// The write lock is given back: SQLite does not let a truncate run while
	// it is held.
	if _, err := d.sealConn.ExecContext(ctx, "ROLLBACK"); err != nil {
		return fmt.Errorf("driver: unseal: %w", err)
	}
	sealed = false

	res := reclaimResult{Done: !st.Busy, Stall: time.Since(start), Frames: st.Checkpointed}

	// The log is shrunk. The truncate writes back the frames that the
	// passive checkpoint did not write back.
	truncated, err := d.shrink(ctx)
	res.Truncated = truncated
	switch {
	case err == nil:
		// The whole log was written back and the file was shrunk.
		res.Done = true
		res.Reason = ""
	case st.Busy:
		// The frames are not all in the database file.
		res.Reason = fmt.Sprintf("the checkpoint could not write the whole WAL back: %s", err)
	default:
		// The frames are in the database file and the space of the log is
		// reused: the file was not shrunk.
		res.Reason = err.Error()
	}
	d.setReclaimStats(res)

	if !res.Done {
		return fmt.Errorf("driver: the WAL was not written back: %s", res.Reason)
	}

	// The consumer gave the frames of the log up: the acknowledged position
	// is forgotten and the capture continues in the generation the log is
	// in.
	d.mu.Lock()
	d.clearAck()
	d.walBoundary = walBoundary{}
	d.commitFrames = 0
	d.startFrames = 0
	d.mu.Unlock()
	return nil
}

// stallBudget is the time the business writers may be held back by a
// reclaim.
//
// The writers wait for the write lock with their busy timeout. A reclaim
// that holds the lock longer than that makes a business write fail instead
// of making it wait, so the stall stays below the busy timeout.
func (d *Driver) stallBudget() time.Duration {
	budget := d.cfg.ReclaimTimeout
	if half := d.cfg.BusyTimeout / 2; half > 0 && half < budget {
		budget = half
	}
	return budget
}

// holdBusiness stops the statements of the business for the time of the
// checkpoint.
//
// The readers hold a read mark on the log: a checkpoint cannot write the
// frames of a reader back into the database file. The writers wait for the
// write lock of the reclaim anyway.
//
// The hold belongs to the driver: a business that is quiesced keeps its gate
// closed when the hold is given back.
//
// The wait for the readers that are in flight is bounded by the stall budget.
func (d *Driver) holdBusiness(ctx context.Context) (func(), error) {
	q := d.quiescer
	if q == nil {
		return func() {}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, d.stallBudget())
	release, err := q.Hold(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	return func() {
		cancel()
		release()
	}, nil
}

// holdTruncate stops the statements of the business while the WAL file is
// shrunk.
//
// The hold starts before the write lock is taken: a writer that is waiting
// for the write lock is work in flight, and a hold that starts after the
// lock is taken waits for a writer that cannot finish.
func (d *Driver) holdTruncate(ctx context.Context) (func(), error) {
	q := d.quiescer
	if q == nil {
		held, ok := d.gate.(Quiescer)
		if !ok {
			return func() {}, nil
		}
		q = held
	}
	ctx, cancel := context.WithTimeout(ctx, d.stallBudget())
	release, err := q.Hold(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	return func() {
		cancel()
		release()
	}, nil
}

// waitForAck waits until the consumer has acknowledged the given number of
// frames.
//
// The wait ends with an error when the deadline passes or the context is
// done.
func (d *Driver) waitForAck(ctx context.Context, frames uint64, deadline time.Time, interval time.Duration) error {
	var f *os.File
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	for d.ackFramesOfFile(&f) < frames {
		if time.Now().After(deadline) {
			return errAckTimeout
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
	return nil
}

// errAckTimeout reports that the consumer did not acknowledge the frames in
// time.
var errAckTimeout = errors.New("driver: the capture position was not acknowledged in time")

// truncate shrinks the WAL file.
//
// Truncating the WAL opens a new generation, so it may only happen when every
// frame of the WAL has been acknowledged. The read pin has to be released
// before, because truncating waits for the readers of the WAL.
//
// SQLite does not let a truncate run while the write lock is held, so the
// write lock of the reclaim is given back before. The business is held
// across that unlock: a write that restarts the WAL starts a new generation
// with fewer frames, and a truncate of that generation would drop the new
// frames. The salts of the generation that was reclaimed have to be the
// ones on disk.
func (d *Driver) truncate(ctx context.Context, acknowledged uint64, salt1, salt2 uint32) (bool, error) {
	onDisk, err := wal.ReadHeader(d.walPath)
	if err != nil {
		if errors.Is(err, wal.ErrNoWAL) {
			return false, nil
		}
		return false, err
	}
	if onDisk.Salt1 != salt1 || onDisk.Salt2 != salt2 {
		return false, nil
	}
	log, err := d.walFrameCount(ctx)
	if err != nil {
		return false, err
	}
	if uint64(log) > acknowledged {
		return false, fmt.Errorf("driver: the WAL holds %d frames but only %d are acknowledged", log, acknowledged)
	}
	return d.shrink(ctx)
}

// shrink shrinks the WAL file.
//
// The read pin has to be released before, because truncating waits for the
// readers of the WAL. The same holds for the read marks of the snapshots:
// they hold the log and the business may not stand still while it waits.
func (d *Driver) shrink(ctx context.Context) (bool, error) {
	d.releasePin()
	if d.snapshotHoldsLog() {
		return false, errors.New("driver: a snapshot holds the write-ahead log")
	}

	st, err := d.checkpoint(ctx, "TRUNCATE")
	if err != nil {
		return false, err
	}
	if st.Busy {
		return false, fmt.Errorf("driver: the WAL could not be truncated, a reader is using it")
	}
	return true, nil
}

// ackFrames returns the number of frames the consumer has acknowledged in
// the current WAL generation.
//
// An acknowledgement of an older generation says nothing about the frames of
// the current one, so it counts as nothing. The generation of the log on
// disk is the measure: SQLite restarts the WAL on a write, and the capture
// cursor sees that restart only on the next scan.
func (d *Driver) ackFrames() uint64 {
	hdr, err := wal.ReadHeader(d.walPath)
	if err != nil {
		return 0
	}
	return d.ackFramesOf(hdr)
}

// ackFramesOfFile returns the acknowledged frames, reading the WAL header
// from an open file. The file is opened on the first call and kept for the
// rest of the wait.
func (d *Driver) ackFramesOfFile(f **os.File) uint64 {
	if *f == nil {
		opened, err := os.Open(d.walPath)
		if err != nil {
			return 0
		}
		*f = opened
	}
	var head [wal.HeaderSize]byte
	if _, err := (*f).ReadAt(head[:], 0); err != nil {
		_ = (*f).Close()
		*f = nil
		return 0
	}
	hdr, err := wal.ParseHeader(head[:])
	if err != nil {
		return 0
	}
	return d.ackFramesOf(hdr)
}

func (d *Driver) ackFramesOf(hdr wal.Header) uint64 {
	d.mu.Lock()
	ack := d.ack
	ackSet := d.ackSet
	d.mu.Unlock()
	if !ackSet {
		return 0
	}
	if ack.Salt1 != hdr.Salt1 || ack.Salt2 != hdr.Salt2 {
		return 0
	}
	return ack.Frame
}

// checkpointAckWaitNeeded reports whether a write-path checkpoint should
// wait for the acknowledgement of the consumer.
//
// After a wait that timed out, the wait is skipped until the
// acknowledgement moves: a consumer whose barrier is longer than the wait
// would otherwise stall every commit.
func (d *Driver) checkpointAckWaitNeeded() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.ckptAckMissed {
		return true
	}
	if d.ackSet != d.ckptAckMissAckSet || (d.ackSet && d.ack != d.ckptAckMissAck) {
		d.ckptAckMissed = false
		return true
	}
	return false
}

func (d *Driver) noteCheckpointAckMiss() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ckptAckMissed = true
	d.ckptAckMissAck = d.ack
	d.ckptAckMissAckSet = d.ackSet
}

func (d *Driver) clearCheckpointAckMiss() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ckptAckMissed = false
}

// unackedFrames returns the number of frames the log holds that the consumer
// did not acknowledge.
//
// An acknowledgement of an older generation says nothing about the frames of
// the current one, so it counts as nothing: the whole log is unacknowledged
// then.
//
// The caller holds the lock of the driver.
func (d *Driver) unackedFrames(log int) int {
	acked := uint64(0)
	if d.ack.sameGeneration(d.cursor) {
		acked = d.ack.Frame
	}
	if log <= 0 || uint64(log) <= acked {
		return 0
	}
	return log - int(acked)
}

// checkpointStats returns the statistics of the last checkpoint.
func (d *Driver) checkpointStats() CheckpointStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ckptStats
}

func (d *Driver) setCheckpointStats(st CheckpointStats) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ckptStats = st
}

// releasePin gives the read mark back.
//
// The caller has to hold the lock of the checkpoint manager.
func (d *Driver) releasePin() {
	d.pin.release()
	d.pin = nil
}
