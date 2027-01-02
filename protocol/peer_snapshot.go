package protocol

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cnlangzi/sqlite-relay/segment"
)

// errSnapshotRestart reports that the snapshot download starts over from the
// beginning: the partial file and the resume record are thrown away.
var errSnapshotRestart = errors.New("protocol: the snapshot download restarts")

// snapshotDownload coordinates the lanes of one snapshot download.
type snapshotDownload struct {
	b     *Peer
	addr  string
	lanes int

	ctx    context.Context
	cancel context.CancelFunc

	// resume is the partial snapshot the sink held when the download
	// started. It is nil when the download starts from the beginning.
	resume *SnapshotResume

	mu        sync.Mutex
	failed    error
	haveMeta  bool
	meta      SnapshotMeta
	beginDone chan struct{}
	beginErr  error
	writer    SnapshotWriter
	laneNext  []uint64
	started   bool

	wg sync.WaitGroup
}

// runSnapshot downloads the snapshot of the peer with its lanes.
//
// It reports whether a lane finished a handshake and the error of the
// download. An installed snapshot of the incremental mode returns nil: the
// peer opens the ordinary session for the increments of the stream. An
// installed copy of the full mode returns errSnapshotInstalled.
func (b *Peer) runSnapshot(ctx context.Context, addr string) (bool, error) {
	lanes := b.cfg.SnapshotLanes
	if lanes < 1 || lanes > MaxSnapshotLanes {
		return false, fmt.Errorf("protocol: the number of the snapshot lanes is %d", lanes)
	}
	dl := &snapshotDownload{
		b:     b,
		addr:  addr,
		lanes: lanes,
	}
	if resume, ok := b.snapSink.ResumeSnapshot(); ok {
		if validSnapshotResume(resume, lanes) {
			dl.resume = &resume
		} else if err := b.snapSink.DiscardSnapshot(); err != nil {
			return false, fmt.Errorf("protocol: discard the partial snapshot: %w", err)
		}
	}
	dctx, cancel := context.WithCancel(ctx)
	dl.ctx = dctx
	dl.cancel = cancel
	defer cancel()

	var resumed uint64
	var total uint64
	if dl.resume != nil {
		total = dl.resume.Meta.Bytes
		for _, got := range dl.resume.Received {
			resumed += got
		}
	}
	b.prepareSnapshotProgress(lanes, resumed, total)

	stopProgress := make(chan struct{})
	var progressWG sync.WaitGroup
	progressWG.Add(1)
	go func() {
		defer progressWG.Done()
		ticker := time.NewTicker(snapshotProgressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopProgress:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				dl.emitProgressTick()
			}
		}
	}()

	var handshaked atomic.Bool
	for lane := range lanes {
		dl.wg.Add(1)
		go func(lane int) {
			defer dl.wg.Done()
			dl.runLane(lane, &handshaked)
		}(lane)
	}
	done := make(chan struct{})
	go func() {
		dl.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		dl.fail(ctx.Err())
		<-done
	}
	close(stopProgress)
	progressWG.Wait()

	if err := dl.err(); err != nil {
		dl.finishProgress(false)
		if errors.Is(err, errSnapshotRestart) {
			if derr := b.snapSink.DiscardSnapshot(); derr != nil {
				return handshaked.Load(), fmt.Errorf("protocol: discard the partial snapshot: %w", derr)
			}
		}
		return handshaked.Load(), err
	}
	if err := ctx.Err(); err != nil {
		dl.finishProgress(false)
		return handshaked.Load(), err
	}
	if b.cfg.Mode != ModeFull {
		if sealer, ok := b.snapSink.(SnapshotSealer); ok {
			if err := sealer.SealSnapshot(ctx); err != nil {
				dl.finishProgress(false)
				return handshaked.Load(), err
			}
			dl.finishProgress(true)
			b.setLastError(nil)
			return handshaked.Load(), nil
		}
	}
	if err := b.snapSink.CommitSnapshot(ctx); err != nil {
		dl.finishProgress(false)
		return handshaked.Load(), err
	}
	dl.finishProgress(true)
	b.setLastError(nil)
	if b.cfg.Mode == ModeFull {
		return handshaked.Load(), errSnapshotInstalled
	}
	return handshaked.Load(), nil
}

// validSnapshotResume reports whether the resume state can be continued with
// the given number of lanes.
func validSnapshotResume(resume SnapshotResume, lanes int) bool {
	if resume.Lanes != lanes || lanes < 1 || lanes > MaxSnapshotLanes {
		return false
	}
	if len(resume.Received) != lanes {
		return false
	}
	for lane, got := range resume.Received {
		start, end := LaneRange(resume.Meta.Bytes, uint8(lane), uint8(lanes))
		if got > end-start {
			return false
		}
	}
	return true
}

// fail records the error that ends the download and wakes the lanes.
func (dl *snapshotDownload) fail(err error) {
	dl.mu.Lock()
	if dl.failed == nil {
		dl.failed = err
	}
	dl.mu.Unlock()
	if dl.cancel != nil {
		dl.cancel()
	}
}

// err returns the error that ended the download.
func (dl *snapshotDownload) err() error {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.failed
}

// finishProgress reports the end of the download to the progress of the
// peer.
func (dl *snapshotDownload) finishProgress(success bool) {
	dl.b.finishSnapshotProgress(success)
}

// emitProgressTick sends the periodic progress of the download.
func (dl *snapshotDownload) emitProgressTick() {
	dl.mu.Lock()
	started := dl.started
	dl.mu.Unlock()
	if !started {
		return
	}
	dl.b.emitSnapshotProgress(dl.b.SnapshotProgress())
}

// runLane downloads the range of one lane until the range is complete.
//
// A lane that breaks is dialed again with the bytes it already received.
func (dl *snapshotDownload) runLane(lane int, handshaked *atomic.Bool) {
	attempt := 0
	for {
		if dl.ctx.Err() != nil || dl.err() != nil {
			return
		}
		started := time.Now()
		hs, err := dl.runLaneSession(dl.ctx, lane)
		if hs {
			handshaked.Store(true)
		}
		if err == nil {
			return
		}
		if dl.ctx.Err() != nil || dl.err() != nil {
			return
		}
		if errors.Is(err, ErrResyncRequired) {
			dl.fail(err)
			return
		}
		dl.b.setLastError(err)
		delay := backoffDelay(dl.b.cfg.BackoffMin, dl.b.cfg.BackoffMax, attempt)
		if hs && time.Since(started) >= dl.b.cfg.HeartbeatInterval {
			attempt = 0
		}
		attempt++
		if sleep(dl.ctx, delay) != nil {
			return
		}
	}
}

// laneHello returns the fields of the hello of a lane.
//
// The hello names the partial snapshot the peer holds: before the manifest
// arrives the resume state is the identity, after it the bytes that the lane
// already wrote are named.
func (dl *snapshotDownload) laneHello(lane int) (offset, epoch, baseline, bytes uint64, checksum [checksumSize]byte) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	if dl.haveMeta && len(dl.laneNext) == dl.lanes {
		meta := dl.meta
		return dl.laneNext[lane], meta.Epoch, meta.BaselineSeq, meta.Bytes, meta.Checksum
	}
	if dl.resume != nil {
		meta := dl.resume.Meta
		start, _ := LaneRange(meta.Bytes, uint8(lane), uint8(dl.lanes))
		return start + dl.resume.Received[lane], meta.Epoch, meta.BaselineSeq, meta.Bytes, meta.Checksum
	}
	return 0, 0, 0, 0, [checksumSize]byte{}
}

// runLaneSession dials a lane and receives its range.
//
// It reports whether the handshake succeeded and the error that ended the
// session. A nil error means that the lane received its whole range.
func (dl *snapshotDownload) runLaneSession(ctx context.Context, lane int) (bool, error) {
	dl.b.noteAttempt()
	c, err := net.Dial("tcp", dl.addr)
	if err != nil {
		return false, err
	}
	cn := newConn(c, dl.b.cfg.MaxFrameBytes, dl.b.cfg.IdleTimeout)
	defer func() { _ = cn.Close() }()

	lctx, lcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-lctx.Done()
		_ = cn.Close()
	}()
	defer func() {
		lcancel()
		wg.Wait()
	}()

	applied, err := dl.b.sink.AppliedSeq(ctx)
	if err != nil {
		return false, err
	}
	token, err := LoadToken(dl.b.cfg.TokenFile)
	if err != nil {
		return false, err
	}
	nonce, err := newNonce()
	if err != nil {
		return false, err
	}
	offset, epoch, baseline, bytes, checksum := dl.laneHello(lane)
	hello := Hello{
		ProtocolVersion:     ProtocolVersion,
		DatabaseID:          segment.DatabaseID(dl.b.cfg.DatabaseID),
		StreamID:            dl.b.cfg.StreamID,
		Epoch:               dl.b.sink.Epoch(),
		NeedsSnapshot:       true,
		Mode:                dl.b.cfg.Mode,
		PeerID:              dl.b.cfg.PeerID,
		AppliedSeq:          applied,
		Lane:                uint8(lane),
		Lanes:               uint8(dl.lanes),
		SnapshotOffset:      offset,
		SnapshotEpoch:       epoch,
		SnapshotBaselineSeq: baseline,
		SnapshotBytes:       bytes,
		SnapshotChecksum:    checksum,
		Nonce:               nonce,
	}
	hello.MAC = clientMAC(token, nonce, hello.macPrefix())
	if err := cn.writeMessage(hello); err != nil {
		return false, err
	}
	t, payload, err := cn.readFrame()
	if err != nil {
		return false, err
	}
	switch t {
	case MsgHelloAck:
	case MsgResyncRequired:
		m, _ := decodeResyncRequired(payload)
		dl.b.setSourceEpoch(m.Epoch)
		return false, fmt.Errorf("%w: the source asks for a new snapshot: %s", ErrResyncRequired, m.Reason)
	case MsgError:
		m, _ := decodeError(payload)
		return false, fmt.Errorf("protocol: the source sent an error: %s", m.Message)
	default:
		return false, fmt.Errorf("%w: the answer of the source is %s", ErrInvalidFrame, t)
	}
	ack, err := decodeHelloAck(payload)
	if err != nil {
		return false, err
	}
	if ack.ProtocolVersion != ProtocolVersion {
		return false, fmt.Errorf("protocol: the source speaks the protocol version %d", ack.ProtocolVersion)
	}
	if !macEqual(ack.MAC, serverMAC(token, nonce, ack.Nonce, ack.macPrefix())) {
		return false, errors.New("protocol: the token does not match")
	}
	if ack.ResumeSeq != hello.AppliedSeq {
		return false, fmt.Errorf("protocol: the source continues after %d, the peer applied %d", ack.ResumeSeq, hello.AppliedSeq)
	}
	dl.b.setSourceEpoch(ack.Epoch)

	// The heartbeat keeps the connection alive while the source produces
	// the snapshot or while the lane waits for its range.
	stopHeartbeat := make(chan struct{})
	var heartbeatWG sync.WaitGroup
	heartbeatWG.Add(1)
	go func() {
		defer heartbeatWG.Done()
		ticker := time.NewTicker(dl.b.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopHeartbeat:
				return
			case <-lctx.Done():
				return
			case <-ticker.C:
				if err := cn.writeMessage(Heartbeat{UnixMillis: uint64(time.Now().UnixMilli())}); err != nil {
					lcancel()
					return
				}
			}
		}
	}()
	defer func() {
		close(stopHeartbeat)
		heartbeatWG.Wait()
	}()

	var (
		haveMeta bool
		writer   SnapshotWriter
		next     uint64
		end      uint64
	)
	for {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		t, payload, err := cn.readFrame()
		if err != nil {
			return true, err
		}
		switch t {
		case MsgHeartbeat:
			if _, err := decodeHeartbeat(payload); err != nil {
				return true, err
			}
		case MsgSnapshotMeta:
			if haveMeta {
				return true, fmt.Errorf("%w: the manifest of the snapshot arrived twice", ErrInvalidMessage)
			}
			meta, err := decodeSnapshotMeta(payload)
			if err != nil {
				return true, err
			}
			w, err := dl.acceptMeta(ctx, meta, lane)
			if err != nil {
				return true, err
			}
			writer = w
			haveMeta = true
			_, end = LaneRange(meta.Bytes, uint8(lane), uint8(dl.lanes))
			dl.mu.Lock()
			if len(dl.laneNext) == dl.lanes {
				next = dl.laneNext[lane]
			} else {
				start, _ := LaneRange(meta.Bytes, uint8(lane), uint8(dl.lanes))
				next = start
			}
			dl.mu.Unlock()
			if next >= end {
				return true, nil
			}
		case MsgSnapshotData:
			if !haveMeta {
				return true, fmt.Errorf("%w: the bytes of the snapshot came before its manifest", ErrInvalidMessage)
			}
			part, err := decodeSnapshotData(payload)
			if err != nil {
				return true, err
			}
			if part.Offset != next {
				return true, fmt.Errorf("%w: the snapshot data is at the offset %d, want %d", ErrInvalidMessage, part.Offset, next)
			}
			start, laneEnd := LaneRange(dl.metaBytes(), uint8(lane), uint8(dl.lanes))
			if part.Offset < start || part.Offset+uint64(len(part.Data)) > laneEnd {
				return true, fmt.Errorf("%w: the snapshot data is out of the range of the lane", ErrInvalidMessage)
			}
			n, err := writer.WriteAt(part.Data, int64(part.Offset))
			if err != nil {
				return true, err
			}
			if n != len(part.Data) {
				return true, io.ErrShortWrite
			}
			next += uint64(n)
			dl.noteWritten(lane, next, uint64(n))
			if next == end {
				return true, nil
			}
		case MsgError:
			m, _ := decodeError(payload)
			return true, fmt.Errorf("protocol: the source sent an error: %s", m.Message)
		case MsgResyncRequired:
			m, _ := decodeResyncRequired(payload)
			dl.b.setSourceEpoch(m.Epoch)
			return true, fmt.Errorf("%w: the source asks for a new snapshot: %s", ErrResyncRequired, m.Reason)
		default:
			return true, fmt.Errorf("%w: the message %s is not expected on a lane", ErrInvalidFrame, t)
		}
	}
}

// metaBytes returns the size of the file of the manifest.
func (dl *snapshotDownload) metaBytes() uint64 {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.meta.Bytes
}

// acceptMeta records the manifest of the snapshot and starts its
// installation once for every lane.
func (dl *snapshotDownload) acceptMeta(ctx context.Context, meta SnapshotMeta, lane int) (SnapshotWriter, error) {
	dl.mu.Lock()
	if dl.failed != nil {
		err := dl.failed
		dl.mu.Unlock()
		return nil, err
	}
	if dl.haveMeta {
		if meta != dl.meta {
			dl.mu.Unlock()
			err := fmt.Errorf("%w: the downloads of the lanes carry different manifests", ErrInvalidMessage)
			dl.fail(errSnapshotRestart)
			dl.b.setLastError(err)
			return nil, errSnapshotRestart
		}
		done := dl.beginDone
		dl.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		dl.mu.Lock()
		defer dl.mu.Unlock()
		if dl.beginErr != nil {
			return nil, dl.beginErr
		}
		if dl.writer == nil {
			return nil, errors.New("protocol: the snapshot did not start")
		}
		return dl.writer, nil
	}
	if dl.resume != nil && dl.resume.Meta != meta {
		dl.mu.Unlock()
		dl.fail(errSnapshotRestart)
		return nil, errSnapshotRestart
	}
	dl.haveMeta = true
	dl.meta = meta
	dl.beginDone = make(chan struct{})
	dl.mu.Unlock()

	w, err := dl.b.snapSink.BeginSnapshot(dl.ctx, meta, dl.lanes)
	dl.mu.Lock()
	if err != nil {
		dl.beginErr = err
		close(dl.beginDone)
		dl.mu.Unlock()
		dl.fail(err)
		return nil, err
	}
	if w == nil {
		err = errors.New("protocol: the snapshot writer is nil")
		dl.beginErr = err
		close(dl.beginDone)
		dl.mu.Unlock()
		dl.fail(err)
		return nil, err
	}
	received := w.Received()
	next := make([]uint64, dl.lanes)
	var initial uint64
	var verr error
	if len(received) != dl.lanes {
		verr = fmt.Errorf("protocol: the snapshot writer holds %d lanes, want %d", len(received), dl.lanes)
	} else {
		for k := range dl.lanes {
			start, end := LaneRange(meta.Bytes, uint8(k), uint8(dl.lanes))
			if received[k] > end-start {
				verr = fmt.Errorf("protocol: the lane %d of the snapshot writer holds %d bytes, its range is %d bytes", k, received[k], end-start)
				break
			}
			next[k] = start + received[k]
			initial += received[k]
		}
	}
	if verr != nil {
		dl.beginErr = verr
		close(dl.beginDone)
		dl.mu.Unlock()
		dl.fail(verr)
		return nil, verr
	}
	dl.writer = w
	dl.laneNext = next
	dl.started = true
	dl.b.beginSnapshotProgress(meta, dl.lanes, initial)
	close(dl.beginDone)
	dl.mu.Unlock()
	return w, nil
}

// noteWritten records the bytes a lane wrote.
func (dl *snapshotDownload) noteWritten(lane int, next, n uint64) {
	dl.mu.Lock()
	if len(dl.laneNext) == dl.lanes {
		dl.laneNext[lane] = next
	}
	dl.mu.Unlock()
	dl.b.noteSnapshotBytes(n)
}

// snapshotProgressState is the live progress of the snapshot download of a
// peer.
type snapshotProgressState struct {
	active    bool
	failed    bool
	received  uint64
	total     uint64
	lanes     int
	startedAt time.Time
	resumed   uint64
	window    rateWindow
}

// SnapshotProgress returns the progress of the snapshot download of the peer.
//
// The rate is the number of bytes per second of the last ten seconds. The
// progress is inactive when no snapshot download is on its way: the rate and
// the ETA are zero then.
func (b *Peer) SnapshotProgress() SnapshotProgress {
	b.progressMu.Lock()
	defer b.progressMu.Unlock()
	st := b.progress
	p := SnapshotProgress{
		Active:    st.active,
		Failed:    st.failed,
		Received:  st.received,
		Total:     st.total,
		Lanes:     st.lanes,
		StartedAt: st.startedAt,
		Resumed:   st.resumed,
	}
	if st.active {
		now := time.Now()
		p.Rate = st.window.rate(now)
		if p.Total > p.Received {
			p.ETA = eta(p.Total-p.Received, p.Rate)
		}
	}
	return p
}

// prepareSnapshotProgress resets the progress state before the lanes dial.
func (b *Peer) prepareSnapshotProgress(lanes int, resumed, total uint64) {
	b.progressMu.Lock()
	defer b.progressMu.Unlock()
	b.progress = snapshotProgressState{
		lanes:    lanes,
		received: resumed,
		total:    total,
		resumed:  resumed,
	}
}

// beginSnapshotProgress marks the download active when the manifest arrived.
func (b *Peer) beginSnapshotProgress(meta SnapshotMeta, lanes int, received uint64) {
	now := time.Now()
	b.progressMu.Lock()
	b.progress.active = true
	b.progress.failed = false
	b.progress.total = meta.Bytes
	b.progress.lanes = lanes
	b.progress.received = received
	b.progress.resumed = received
	b.progress.startedAt = now
	b.progress.window.reset(now, received)
	b.progressMu.Unlock()
	b.emitSnapshotProgress(b.SnapshotProgress())
}

// noteSnapshotBytes records the bytes of a lane that were written.
func (b *Peer) noteSnapshotBytes(n uint64) {
	now := time.Now()
	b.progressMu.Lock()
	if !b.progress.active {
		b.progressMu.Unlock()
		return
	}
	b.progress.received += n
	b.progress.window.add(now, b.progress.received)
	b.progressMu.Unlock()
}

// finishSnapshotProgress marks the download inactive and reports the end.
func (b *Peer) finishSnapshotProgress(success bool) {
	b.progressMu.Lock()
	wasActive := b.progress.active
	if success && b.progress.total > 0 {
		b.progress.received = b.progress.total
	}
	b.progress.active = false
	b.progress.failed = !success
	b.progressMu.Unlock()
	if wasActive {
		b.emitSnapshotProgress(b.SnapshotProgress())
	}
}

// emitSnapshotProgress calls the callback of the progress of the download.
func (b *Peer) emitSnapshotProgress(p SnapshotProgress) {
	if cb := b.cfg.OnSnapshotProgress; cb != nil {
		cb(p)
	}
}
