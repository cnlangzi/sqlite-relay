package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/cnlangzi/sqlite-relay/segment"
)

// snapshotChunkBytes is the number of bytes of the snapshot the source holds
// in memory while it sends it.
const snapshotChunkBytes = 4 << 20

// snapshotRateWindow is the width of the sliding window of the rate of a
// snapshot download.
const snapshotRateWindow = 10 * time.Second

// snapshotResumeWindow is the time a transfer is kept after the last lane of
// the peer ended. The peer may come back within the window and continue the
// download from the bytes it holds.
var snapshotResumeWindow = 10 * time.Minute

// snapshotProgressInterval is the time between two progress messages of a
// snapshot download.
var snapshotProgressInterval = 10 * time.Second

// sessionKey names the session of a peer: a peer has one session per lane.
type sessionKey struct {
	peerID string
	lane   uint8
}

// LaneRange returns the range of the file a lane covers.
func LaneRange(bytes uint64, lane, lanes uint8) (start, end uint64) {
	start = bytes * uint64(lane) / uint64(lanes)
	end = bytes * uint64(lane+1) / uint64(lanes)
	return start, end
}

// sameSnapshotIdentity reports whether the manifest describes the snapshot
// the peer holds.
func sameSnapshotIdentity(meta SnapshotMeta, hello *Hello) bool {
	return hello.SnapshotBytes == meta.Bytes &&
		hello.SnapshotEpoch == meta.Epoch &&
		hello.SnapshotBaselineSeq == meta.BaselineSeq &&
		hello.SnapshotChecksum == meta.Checksum
}

// rateWindow is the sliding window of the rate of a download.
type rateSample struct {
	at    time.Time
	total uint64
}

// rateWindow holds the samples of the bytes of a download over time.
type rateWindow struct {
	samples []rateSample
}

// reset starts the window at the time with the total number of bytes that
// were already done.
func (w *rateWindow) reset(at time.Time, total uint64) {
	w.samples = append(w.samples[:0], rateSample{at: at, total: total})
}

// add records the total number of bytes done at the time.
func (w *rateWindow) add(at time.Time, total uint64) {
	w.samples = append(w.samples, rateSample{at: at, total: total})
	w.prune(at)
}

// prune forgets the samples that are older than the window. The last sample
// before the window is kept: it is the base of the rate of the window.
func (w *rateWindow) prune(now time.Time) {
	cutoff := now.Add(-snapshotRateWindow)
	i := 0
	for i+1 < len(w.samples) && w.samples[i+1].at.Before(cutoff) {
		i++
	}
	if i > 0 {
		n := copy(w.samples, w.samples[i:])
		w.samples = w.samples[:n]
	}
}

// rate returns the number of bytes per second of the sliding window.
func (w *rateWindow) rate(now time.Time) float64 {
	if len(w.samples) < 2 {
		return 0
	}
	w.prune(now)
	cutoff := now.Add(-snapshotRateWindow)
	first := w.samples[0]
	last := w.samples[len(w.samples)-1]
	if !last.at.After(cutoff) {
		return 0
	}
	span := last.at.Sub(first.at).Seconds()
	if span <= 0 || last.total <= first.total {
		return 0
	}
	return float64(last.total-first.total) / span
}

// eta returns the time the remaining bytes need at the rate of the window.
func eta(remaining uint64, rate float64) time.Duration {
	if rate <= 0 || remaining == 0 {
		return 0
	}
	return time.Duration(float64(remaining) / rate * float64(time.Second))
}

// snapshotError is an error of a snapshot that the source tells the peer
// with an error code.
type snapshotError struct {
	code  ErrorCode
	msg   string
	cause error
}

// Error returns the description of the error.
func (e *snapshotError) Error() string {
	if e.cause != nil {
		return e.cause.Error()
	}
	return e.msg
}

// Unwrap returns the error that caused the failure.
func (e *snapshotError) Unwrap() error { return e.cause }

// snapshotResyncError is a snapshot that the source may not serve to the
// peer: the peer takes a new baseline.
type snapshotResyncError struct {
	reason ResyncReason
	epoch  uint64
	seq    uint64
	cause  error
}

// Error returns the description of the error.
func (e *snapshotResyncError) Error() string { return e.cause.Error() }

// Unwrap returns the error that caused the failure.
func (e *snapshotResyncError) Unwrap() error { return e.cause }

// pendingTransfer is the transfer of a snapshot that is being produced.
//
// The lanes of a peer ask for the transfer at the same time: the first one
// produces the snapshot, the others wait for it.
type pendingTransfer struct {
	done chan struct{}
	err  error
}

// snapshotTransfer is the snapshot a peer downloads.
//
// One transfer serves every lane of the peer. The reader is held while the
// peer may come back for the rest of the file: it is closed when the resume
// window is over or when the stream of the source moved on.
type snapshotTransfer struct {
	peerID string
	mode   Mode
	meta   SnapshotMeta
	reader io.ReaderAt
	closer io.Closer
	lanes  uint8

	// lanesList holds the state of every lane. The state is guarded by the
	// lock of the source.
	lanesList []*transferLane
	// active holds the session of every lane that is on the line.
	active map[uint8]*sourceSession
	// idleTimer fires when no lane is on the line.
	idleTimer *time.Timer
	// closed reports that the transfer is of no use any more.
	closed bool
	// complete reports that every lane received its range.
	complete bool

	startedAt time.Time
	resumed   uint64
	served    uint64
	window    rateWindow
}

// transferLane is the state of one lane of a transfer.
type transferLane struct {
	index     uint8
	start     uint64
	end       uint64
	offset    uint64
	complete  bool
	attached  bool
	sessionID uint64
	// transferring reports that the session of the lane is on the line.
	transferring bool
}

// transferred returns the number of bytes of the lane that are on the disk
// of the peer.
func (l *transferLane) transferred() uint64 {
	if l.offset <= l.start {
		return 0
	}
	return l.offset - l.start
}

// newSnapshotTransfer returns a transfer for the manifest.
func newSnapshotTransfer(peerID string, mode Mode, meta SnapshotMeta, reader io.ReaderAt, closer io.Closer, lanes uint8) *snapshotTransfer {
	now := time.Now()
	t := &snapshotTransfer{
		peerID:    peerID,
		mode:      mode,
		meta:      meta,
		reader:    reader,
		closer:    closer,
		lanes:     lanes,
		lanesList: make([]*transferLane, lanes),
		active:    map[uint8]*sourceSession{},
		startedAt: now,
	}
	for i := range int(lanes) {
		start, end := LaneRange(meta.Bytes, uint8(i), lanes)
		t.lanesList[i] = &transferLane{
			index:    uint8(i),
			start:    start,
			end:      end,
			offset:   start,
			complete: start == end,
		}
	}
	t.window.reset(now, 0)
	t.complete = t.allCompleteLocked()
	return t
}

// allCompleteLocked reports whether every lane of the transfer received its
// range.
func (t *snapshotTransfer) allCompleteLocked() bool {
	for _, l := range t.lanesList {
		if !l.complete {
			return false
		}
	}
	return true
}

// armIdleLocked starts the resume window when no lane is on the line.
//
// The caller holds the lock of the source.
func (s *Source) armIdleLocked(t *snapshotTransfer) {
	if t.closed || t.idleTimer != nil || len(t.active) > 0 {
		return
	}
	if s.transfers[t.peerID] != t {
		return
	}
	t.idleTimer = time.AfterFunc(snapshotResumeWindow, func() { s.expireTransfer(t) })
}

// expireTransfer closes the transfer when the resume window is over.
func (s *Source) expireTransfer(t *snapshotTransfer) {
	s.mu.Lock()
	if s.transfers[t.peerID] != t || t.closed || len(t.active) > 0 {
		s.mu.Unlock()
		return
	}
	delete(s.transfers, t.peerID)
	t.closed = true
	t.idleTimer = nil
	closer := t.closer
	s.mu.Unlock()
	if closer != nil {
		_ = closer.Close()
	}
}

// dropTransferLocked removes the transfer of the source.
//
// The caller holds the lock of the source. The returned closer is closed
// outside of the lock.
func (s *Source) dropTransferLocked(t *snapshotTransfer) io.Closer {
	if s.transfers[t.peerID] == t {
		delete(s.transfers, t.peerID)
	}
	t.closed = true
	if t.idleTimer != nil {
		t.idleTimer.Stop()
		t.idleTimer = nil
	}
	return t.closer
}

// DropTransfer discards the snapshot transfer of the peer and closes its
// reader.
//
// The peer has to ask for a new snapshot: the bytes it holds of the transfer
// are of no use to it.
func (s *Source) DropTransfer(peerID string) {
	s.mu.Lock()
	t, ok := s.transfers[peerID]
	var closer io.Closer
	if ok {
		closer = s.dropTransferLocked(t)
	}
	s.mu.Unlock()
	if closer != nil {
		_ = closer.Close()
	}
}

// snapshotTransferFor returns the transfer of a peer, it starts one when the
// peer has none.
//
// The fresh flag reports that the peer holds no partial snapshot: a transfer
// that is complete is of no use to it, it takes a new snapshot. A fresh hello
// with another number of lanes ends the transfer as well: the peer changed
// its configuration and the old transfer is of no use to it.
//
// The validated flag reports that the caller took part in the creation of the
// transfer: the epoch of the snapshot was checked before the transfer was
// registered. The lanes that waited on the same pending transfer belong to
// the transfer the first lane created.
func (s *Source) snapshotTransferFor(ctx context.Context, peerID string, mode Mode, lanes uint8, fresh bool) (*snapshotTransfer, bool, error) {
	waited := false
	for {
		s.mu.Lock()
		if p, ok := s.pending[peerID]; ok {
			waited = true
			s.mu.Unlock()
			select {
			case <-p.done:
				if p.err != nil {
					return nil, false, p.err
				}
				// The transfer may have been replaced or dropped while the
				// caller waited: look it up again.
				continue
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		if t, ok := s.transfers[peerID]; ok && !t.closed {
			if fresh && (t.lanes != lanes || (t.complete && len(t.active) == 0)) {
				closer := s.dropTransferLocked(t)
				s.mu.Unlock()
				if closer != nil {
					_ = closer.Close()
				}
				continue
			}
			s.mu.Unlock()
			return t, waited, nil
		}
		p := &pendingTransfer{done: make(chan struct{})}
		s.pending[peerID] = p
		s.mu.Unlock()

		var t *snapshotTransfer
		var err error
		provider := s.provider
		if provider == nil {
			err = &snapshotError{code: CodeProtocol, msg: "the source cannot produce a snapshot", cause: errors.New("protocol: the source cannot produce a snapshot")}
		} else {
			meta, r, serr := provider.Snapshot(WithSnapshotPeer(WithSnapshotMode(ctx, mode), peerID))
			if serr != nil {
				err = &snapshotError{code: CodeProtocol, msg: "the snapshot failed", cause: fmt.Errorf("protocol: the snapshot failed: %w", serr)}
			} else if ctx.Err() != nil {
				_ = r.Close()
				err = ctx.Err()
			} else if reader, ok := r.(io.ReaderAt); !ok {
				_ = r.Close()
				err = &snapshotError{code: CodeProtocol, msg: "the snapshot cannot be read at an offset", cause: errors.New("protocol: the snapshot cannot be read at an offset")}
			} else if meta.DatabaseID != segment.DatabaseID(s.cfg.DatabaseID) {
				_ = r.Close()
				err = &snapshotError{code: CodeIdentity, msg: "the snapshot belongs to another database", cause: errors.New("protocol: the snapshot belongs to another database")}
			} else if epoch := s.src.Epoch(); meta.Epoch != epoch {
				_ = r.Close()
				err = &snapshotResyncError{
					reason: ResyncEpochMismatch,
					epoch:  meta.Epoch,
					seq:    meta.BaselineSeq,
					cause:  fmt.Errorf("%w: the epoch of the snapshot is %d, the epoch of the source is %d", ErrResyncRequired, meta.Epoch, epoch),
				}
			} else {
				s.mu.Lock()
				if cerr := ctx.Err(); cerr != nil {
					// The session ended while the snapshot was prepared: the
					// transfer may not be registered after the drop.
					s.mu.Unlock()
					_ = r.Close()
					err = cerr
				} else {
					t = newSnapshotTransfer(peerID, mode, meta, reader, r, lanes)
					s.transfers[peerID] = t
					s.armIdleLocked(t)
					s.mu.Unlock()
				}
			}
		}

		s.mu.Lock()
		delete(s.pending, peerID)
		p.err = err
		close(p.done)
		s.mu.Unlock()
		if err != nil {
			return nil, false, err
		}
		return t, true, nil
	}
}

// snapshotSendError sends the error of the source to the session.
func (sess *sourceSession) snapshotSendError(err error) error {
	var se *snapshotError
	if errors.As(err, &se) {
		sess.sendError(se.code, se.msg)
		return se
	}
	var re *snapshotResyncError
	if errors.As(err, &re) {
		sess.sendResync(re.reason, re.epoch, re.seq)
		return re
	}
	return err
}

// snapshotLaneSend attaches the session to the transfer and sends its range.
//
// A peer that holds a partial snapshot of another identity gets the manifest
// of the transfer without any data: the lane ends with a nil error after the
// manifest.
func (sess *sourceSession) snapshotLaneSend(ctx context.Context) error {
	s := sess.src
	var t *snapshotTransfer
	for {
		sess.mu.Lock()
		hello := Hello{
			Lane:                sess.lane,
			Lanes:               sess.lanes,
			SnapshotOffset:      sess.snapshotOffset,
			SnapshotEpoch:       sess.snapshotEpoch,
			SnapshotBaselineSeq: sess.snapshotBaselineSeq,
			SnapshotBytes:       sess.snapshotBytes,
			SnapshotChecksum:    sess.snapshotChecksum,
		}
		mode := sess.mode
		sess.mu.Unlock()
		fresh := hello.SnapshotBytes == 0
		var err error
		var validated bool
		t, validated, err = s.snapshotTransferFor(ctx, sess.peerID, mode, hello.Lanes, fresh)
		if err != nil {
			return sess.snapshotSendError(err)
		}
		s.mu.Lock()
		if t.closed || s.transfers[sess.peerID] != t {
			s.mu.Unlock()
			continue
		}
		if !validated {
			if epoch := s.src.Epoch(); epoch != t.meta.Epoch {
				closer := s.dropTransferLocked(t)
				s.mu.Unlock()
				if closer != nil {
					_ = closer.Close()
				}
				sess.sendResync(ResyncEpochMismatch, epoch, t.meta.BaselineSeq)
				return fmt.Errorf("%w: the epoch of the snapshot is %d, the epoch of the source is %d", ErrResyncRequired, t.meta.Epoch, epoch)
			}
		}
		if hello.Lanes != t.lanes {
			s.mu.Unlock()
			sess.sendError(CodeProtocol, "the lanes of the snapshot do not match the transfer")
			return fmt.Errorf("protocol: the snapshot has %d lanes, the peer asked for %d", t.lanes, hello.Lanes)
		}
		start, end := LaneRange(t.meta.Bytes, hello.Lane, hello.Lanes)
		mismatch := hello.SnapshotBytes != 0 && !sameSnapshotIdentity(t.meta, &hello)
		var from uint64
		if mismatch {
			// The peer holds a partial snapshot of another identity: the
			// manifest tells it so and the lane ends without any data.
			s.mu.Unlock()
			if err := sess.conn.writeMessage(t.meta); err != nil {
				return err
			}
			return nil
		}
		if fresh {
			if hello.SnapshotOffset != 0 && (hello.SnapshotOffset < start || hello.SnapshotOffset > end) {
				s.mu.Unlock()
				sess.sendError(CodeProtocol, "the offset of the snapshot is out of the range of the lane")
				return fmt.Errorf("protocol: the offset %d of the snapshot is out of the range [%d, %d]", hello.SnapshotOffset, start, end)
			}
			from = start
		} else {
			if hello.SnapshotOffset < start || hello.SnapshotOffset > end {
				s.mu.Unlock()
				sess.sendError(CodeProtocol, "the offset of the snapshot is out of the range of the lane")
				return fmt.Errorf("protocol: the offset %d of the snapshot is out of the range [%d, %d]", hello.SnapshotOffset, start, end)
			}
			from = hello.SnapshotOffset
		}
		lane := t.lanesList[hello.Lane]
		if fresh {
			lane.offset = lane.start
			lane.complete = lane.start == lane.end
		}
		if !fresh && !lane.attached && from > start {
			t.resumed += from - start
		}
		if from > lane.offset {
			lane.offset = from
		}
		if from >= end {
			lane.offset = lane.end
			lane.complete = true
		}
		lane.attached = true
		lane.sessionID = sess.id
		lane.transferring = true
		sess.transfer = t
		t.active[hello.Lane] = sess
		if t.idleTimer != nil {
			t.idleTimer.Stop()
			t.idleTimer = nil
		}
		t.complete = t.allCompleteLocked()
		s.mu.Unlock()

		if err := sess.conn.writeMessage(t.meta); err != nil {
			return err
		}
		if from >= end {
			// The lane holds its whole range: it only needed the manifest.
			return nil
		}
		return sess.sendSnapshotRange(ctx, t, from, end)
	}
}

// sendSnapshotRange sends the bytes of a lane from the offset to the end.
func (sess *sourceSession) sendSnapshotRange(ctx context.Context, t *snapshotTransfer, from, end uint64) error {
	chunk := int64(snapshotChunkBytes)
	if limit := sess.src.cfg.MaxFrameBytes; limit > 0 && limit < chunk {
		chunk = limit
	}
	buf := make([]byte, chunk)
	pos := from
	for pos < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := uint64(len(buf))
		if rest := end - pos; rest < n {
			n = rest
		}
		read, err := t.reader.ReadAt(buf[:n], int64(pos))
		if read > 0 {
			if werr := sess.conn.writeMessage(SnapshotData{Offset: pos, Data: buf[:read]}); werr != nil {
				return werr
			}
			pos += uint64(read)
			sess.src.mu.Lock()
			lane := t.lanesList[sess.lane]
			if pos > lane.offset {
				lane.offset = pos
			}
			if pos >= lane.end {
				lane.complete = true
			}
			t.served += uint64(read)
			t.window.add(time.Now(), t.served)
			t.complete = t.allCompleteLocked()
			sess.src.mu.Unlock()
		}
		if err != nil {
			if errors.Is(err, io.EOF) && pos >= end {
				break
			}
			return fmt.Errorf("protocol: read the snapshot: %w", err)
		}
		if read == 0 {
			return fmt.Errorf("protocol: read the snapshot: %w", io.ErrNoProgress)
		}
	}
	if pos < end {
		return fmt.Errorf("protocol: the snapshot ended at %d, the lane ends at %d", pos, end)
	}
	return nil
}

// SnapshotProgress returns the progress of the snapshot download of the peer.
//
// The progress is aggregated over the lanes of the transfer. A peer without a
// transfer has an inactive progress of zero.
func (s *Source) SnapshotProgress(peerID string) SnapshotProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.transfers[peerID]
	if !ok {
		return SnapshotProgress{}
	}
	p := SnapshotProgress{
		Total:     t.meta.Bytes,
		Lanes:     int(t.lanes),
		StartedAt: t.startedAt,
		Resumed:   t.resumed,
		Active:    !t.complete && len(t.active) > 0,
	}
	for _, l := range t.lanesList {
		p.Received += l.transferred()
	}
	if p.Active {
		now := time.Now()
		p.Rate = t.window.rate(now)
		if p.Total > p.Received {
			p.ETA = eta(p.Total-p.Received, p.Rate)
		}
	}
	return p
}
