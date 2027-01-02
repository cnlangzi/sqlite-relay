package source

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// releasedPeer is a peer that does not hold the threshold of the garbage
// collection back.
//
// A peer is in the map of the released peers as long as it is behind.
type releasedPeer struct {
	// seq is the sequence number the peer had when it was released.
	seq uint64
}

// gcLoop collects the segments every peer acknowledged.
func (p *Peer) gcLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.GCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		p.collectMu.Lock()
		err := p.collect(ctx)
		p.collectMu.Unlock()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.fail(sourceCollect, err)
		} else {
			// The collection worked: the failure of an earlier round is over.
			p.heal(sourceCollect)
		}
		// The stream of the segments is given up when a transaction does not
		// fit into the spool: it never will.
		if err := p.giveUpTheStreamThatDoesNotFit(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			p.fail(sourceCollect, err)
		}
	}
}

// collectSegments runs the collection of the spool and remembers the bytes
// and the last sequence number of the segments it removed: the rate window
// of the peers counts the bytes they applied after the segments are gone.
//
// The caller holds the lock of the collection.
func (p *Peer) collectSegments(ctx context.Context, epoch, threshold uint64) (spool.GCResult, error) {
	before, berr := p.sp.Segments()
	res, err := p.sp.GC(ctx, epoch, threshold)
	if err == nil && berr == nil {
		p.noteCollected(epoch, before, res)
	}
	return res, err
}

// collect writes the acknowledgements of the peers into the spool and
// collects the segments they all acknowledged.
//
// The acknowledgements are written before the segments are removed: a segment
// that is removed may not be sent again.
//
// A source that never had a peer collects the segments of the spool freely:
// nothing holds them back.
//
// The spool is not allowed to grow for ever: a peer that is the most behind
// does not hold the threshold back when the spool holds more bytes than it
// should. The peer finds the gap when it comes back and it takes a new
// snapshot.
//
// The caller holds the lock of the collection: the loop of the collection and
// the watchdog of the primary database collect at the same time.
func (p *Peer) collect(ctx context.Context) error {
	if err := p.storeAcks(ctx); err != nil {
		return err
	}
	acks, err := p.sp.PeerAcks()
	if err != nil {
		return err
	}
	if p.neverHadPeer(acks) {
		return p.collectFreely(ctx)
	}
	p.rejoinCaughtUp()
	for {
		epoch := p.sp.Epoch()
		threshold := p.gcThreshold(epoch, acks)
		p.mu.Lock()
		p.threshold = threshold
		p.mu.Unlock()
		if _, err := p.collectSegments(ctx, epoch, threshold); err != nil {
			if !errors.Is(err, spool.ErrWrongEpoch) {
				return err
			}
			// The stream moved on: the threshold belongs to a stream that is
			// gone. The collection runs again with the acknowledgements of the
			// stream that is alive.
			acks, err = p.sp.PeerAcks()
			if err != nil {
				return err
			}
			continue
		}
		if !p.sp.Stats().Warn {
			return nil
		}
		if !p.releaseLaggard() {
			// The spool is too large and no peer is behind another one. A
			// runtime with a single peer that does not apply the stream holds
			// the stream back: the stream is of no use to it and the space is
			// free again. The peer finds the gap when it comes back and it
			// takes a new baseline.
			if p.singlePeerStuck() {
				end, err := p.durableSeq()
				if err != nil {
					return err
				}
				p.mu.Lock()
				p.threshold = end
				p.mu.Unlock()
				if _, err := p.collectSegments(ctx, epoch, end); err != nil {
					if errors.Is(err, spool.ErrWrongEpoch) {
						continue
					}
					return err
				}
			}
			return nil
		}
	}
}

// neverHadPeer reports that no peer ever connected to the source.
//
// The peers of the spool are the ones that consumed the stream before the
// runtime started, the peers of the protocol are the ones that showed up
// since. A source that never had a peer has no backup to keep: the segments
// of the spool are of no use to anyone.
//
// A full peer does not consume the stream: it is not a peer that holds the
// stream back.
//
// A peer that is on the line but that did not finish its handshake is not
// known yet: the collection may take the segments it is about to ask for. It
// has no baseline then: it takes a snapshot of the primary database.
func (p *Peer) neverHadPeer(acks []spool.PeerAck) bool {
	for _, ack := range acks {
		if p.isDisabled(ack.ID) {
			continue
		}
		return false
	}
	if p.drv.Capturing() {
		// The runtime captures: the stream of the segments belongs to the
		// peers that take a baseline.
		return false
	}
	for _, ack := range p.proto.PeerAcks() {
		if p.isDisabled(ack.ID) {
			continue
		}
		if ack.Mode != protocol.ModeFull {
			return false
		}
	}
	return true
}

// collectFreely collects the segments of the spool when no peer ever
// connected.
//
// The retention of the configuration does not hold the segments back: no peer
// needs them and a peer that comes later takes a snapshot. The durable
// acknowledgement of the spool is not rolled back: the increments were
// captured and the driver may write the frames of the log back into the
// database.
func (p *Peer) collectFreely(ctx context.Context) error {
	ack, err := p.sp.Durable()
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.threshold = ack.Seq
	p.mu.Unlock()
	epoch := p.sp.Epoch()
	before, berr := p.sp.Segments()
	res, err := p.sp.Collect(ctx)
	if err == nil && berr == nil {
		p.noteCollected(epoch, before, res)
	}
	return err
}

// storeAcks writes the acknowledgements of the peers into the spool.
//
// The acknowledgement of a peer is written after the peer applied and
// persisted the segments up to that sequence number.
//
// The acknowledgement of a peer that belongs to another generation of the
// stream is not written: the number of the old stream says nothing about the
// segments of the new one and it may not be used to collect them.
//
// The acknowledgement of a full peer is not written either: the peer does
// not consume the stream and a runtime that only had full peers does not
// capture when it starts again.
func (p *Peer) storeAcks(ctx context.Context) error {
	epoch := p.sp.Epoch()
	for _, ack := range p.proto.PeerAcks() {
		if ack.Mode == protocol.ModeFull || p.isDisabled(ack.ID) {
			continue
		}
		if ack.Epoch != epoch {
			continue
		}
		p.mu.Lock()
		written, ok := p.ackSeq[ack.ID]
		p.mu.Unlock()
		if ok && written == ack.Seq {
			continue
		}
		if err := p.sp.SetPeerAck(ctx, ack.ID, epoch, ack.Seq); err != nil {
			if errors.Is(err, spool.ErrWrongEpoch) {
				// The stream moved on: the acknowledgements of the peers
				// belong to a stream that is gone.
				return nil
			}
			return err
		}
		p.mu.Lock()
		p.ackSeq[ack.ID] = ack.Seq
		p.mu.Unlock()
	}
	return nil
}

// gcThreshold returns the sequence number every peer that is not released
// acknowledged.
//
// A peer whose acknowledgement belongs to another generation of the stream
// counts as zero: it has to acknowledge the stream of the source again.
//
// A peer that downloads a baseline holds the threshold back at the baseline
// of its download: the segments below it are of no use to the peer, the
// baseline holds them.
//
// The threshold never names a sequence number that no peer acknowledged: the
// segments at the end of the stream are needed by the peers that are on the
// line. Every peer that is released is an exception: the stream belongs to
// nobody then and the end of the stream may be collected.
func (p *Peer) gcThreshold(epoch uint64, acks []spool.PeerAck) uint64 {
	inflight := p.snapshotBaselines(epoch)
	min := uint64(math.MaxUint64)
	seen := map[string]bool{}
	for _, a := range acks {
		if p.isDisabled(a.ID) {
			continue
		}
		seen[a.ID] = true
		if p.isReleased(a.ID) {
			continue
		}
		seq := effectiveSeq(a.Epoch, a.Seq, epoch)
		if b, ok := inflight[a.ID]; ok && b > seq {
			seq = b
		}
		if seq < min {
			min = seq
		}
	}
	// A peer that downloads a baseline and that the spool does not know yet
	// holds the threshold back as well.
	for id, seq := range inflight {
		if seen[id] || p.isReleased(id) {
			continue
		}
		if seq < min {
			min = seq
		}
	}
	if min == math.MaxUint64 {
		if len(acks) == 0 {
			// No peer acknowledged anything yet: the segments of the stream
			// are the data the peers that connect need. A disabled peer that
			// never acknowledged anything holds nothing back.
			return 0
		}
		// Every peer was released or disabled: the threshold is the end of
		// the stream. The segments of the stream are of no use to the peers
		// any more, a peer that comes back finds the gap and takes a new
		// baseline.
		end, err := p.durableSeq()
		if err != nil {
			return 0
		}
		return end
	}
	return min
}

// snapshotBaselines returns the baseline of the sessions that transfer a
// snapshot.
//
// The baseline of a session is the boundary of the snapshot it transfers: the
// segments below it are of no use to the peer, the snapshot holds them. The
// baseline belongs to the session: it is not the acknowledgement of the peer
// and it is not written to the disk.
func (p *Peer) snapshotBaselines(epoch uint64) map[string]uint64 {
	out := map[string]uint64{}
	for _, sess := range p.proto.SnapshotSessions() {
		if sess.Mode == protocol.ModeFull {
			// A peer of the full mode takes a copy of the primary database: it
			// consumes no segment of the stream and its copy holds the
			// threshold back for nothing.
			continue
		}
		if p.isDisabled(sess.PeerID) {
			continue
		}
		if sess.Epoch != epoch {
			// The stream moved on: the baseline belongs to a stream that is
			// gone.
			continue
		}
		// The baseline of the peer is the highest baseline of its lanes.
		if cur, ok := out[sess.PeerID]; !ok || sess.BaselineSeq > cur {
			out[sess.PeerID] = sess.BaselineSeq
		}
	}
	return out
}

// durableSeq returns the sequence number of the last transaction that is
// durable in the spool.
func (p *Peer) durableSeq() (uint64, error) {
	ack, err := p.sp.Durable()
	if err != nil {
		return 0, err
	}
	return ack.Seq, nil
}

// effectiveSeq returns the sequence number a peer acknowledged.
//
// The acknowledgement of a peer that belongs to another generation of the
// stream counts as zero.
func effectiveSeq(ackEpoch, ackSeq, epoch uint64) uint64 {
	if ackEpoch != epoch {
		return 0
	}
	return ackSeq
}

// releaseLaggard releases the peer that is the most behind.
//
// The peer does not hold the threshold back any more: the segments it did
// not apply may be collected. The report tells whether a peer was released.
//
// A peer that is not behind any other peer does not hold the threshold back:
// it is not released.
func (p *Peer) releaseLaggard() bool {
	acks, err := p.sp.PeerAcks()
	if err != nil {
		return false
	}
	epoch := p.sp.Epoch()
	p.mu.Lock()
	defer p.mu.Unlock()
	ref := uint64(0)
	for _, a := range acks {
		if p.disabledLocked(a.ID) {
			continue
		}
		if seq := p.effectiveBoundary(a.ID, effectiveSeq(a.Epoch, a.Seq, epoch)); seq > ref {
			ref = seq
		}
	}
	var laggard string
	lag := uint64(math.MaxUint64)
	for _, a := range acks {
		if p.disabledLocked(a.ID) {
			continue
		}
		if _, ok := p.released[a.ID]; ok {
			continue
		}
		seq := p.effectiveBoundary(a.ID, effectiveSeq(a.Epoch, a.Seq, epoch))
		if seq >= ref {
			// A peer that is not behind any other peer does not hold the
			// threshold back: it is not released.
			continue
		}
		if seq < lag {
			lag = seq
			laggard = a.ID
		}
	}
	if laggard == "" {
		return false
	}
	p.released[laggard] = releasedPeer{seq: lag}
	return true
}

// stuckThreshold is the time the single peer of a runtime may not apply the
// stream before the stream is of no use to it.
const stuckThreshold = 5 * time.Second

// singlePeerStuck reports that the runtime has a single peer that does not
// apply the stream.
//
// The peer has been on the line for a while and it did not acknowledge
// anything: it is gone or it is stuck. The stream of the segments is of no use
// to it and the space of the spool is free again.
//
// A peer that downloads a baseline holds the collection back at the baseline
// of its download: the segments below it are of no use to the peer and the
// baseline holds them. Such a peer does not hold the collection back for
// nothing and the stream is of no use to it neither.
func (p *Peer) singlePeerStuck() bool {
	acks, err := p.sp.PeerAcks()
	if err != nil {
		return false
	}
	enabled := make([]spool.PeerAck, 0, len(acks))
	for _, a := range acks {
		if !p.isDisabled(a.ID) {
			enabled = append(enabled, a)
		}
	}
	if len(enabled) != 1 {
		return false
	}
	a := enabled[0]
	epoch := p.sp.Epoch()
	if p.effectiveBoundary(a.ID, effectiveSeq(a.Epoch, a.Seq, epoch)) != 0 {
		// The peer applies the stream or it downloads a baseline.
		return false
	}
	return time.Since(a.UpdatedAt) > stuckThreshold
}

// rejoinCaughtUp releases the hold of the peers that caught up.
//
// A peer that was released and that acknowledged the sequence number of the
// stream again holds the threshold back.
func (p *Peer) rejoinCaughtUp() {
	acks, err := p.sp.PeerAcks()
	if err != nil {
		return
	}
	epoch := p.sp.Epoch()
	max := uint64(0)
	for _, a := range acks {
		if p.isDisabled(a.ID) {
			continue
		}
		if seq := effectiveSeq(a.Epoch, a.Seq, epoch); seq > max {
			max = seq
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range acks {
		if p.disabledLocked(a.ID) {
			continue
		}
		rel, ok := p.released[a.ID]
		if !ok {
			continue
		}
		seq := effectiveSeq(a.Epoch, a.Seq, epoch)
		if seq > rel.seq && seq >= max {
			delete(p.released, a.ID)
		}
	}
}

// isReleased reports whether the peer does not hold the threshold back.
func (p *Peer) isReleased(peerID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.released[peerID]
	return ok
}
