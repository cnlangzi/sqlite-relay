package source

import (
	"context"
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
		if err := p.collect(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			p.setError(err)
			continue
		}
		// The chain of the segments is given up when the log of the primary
		// database grew past its limit and the capture stands still.
		if err := p.abandonIfTooLarge(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			p.setError(err)
		}
	}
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
func (p *Peer) collect(ctx context.Context) error {
	// The activation of the capture holds the lock: the collection may not
	// take the chain of the segments away while the runtime starts it.
	p.activateMu.Lock()
	defer p.activateMu.Unlock()

	p.checkBaseline()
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
		threshold := p.gcThreshold(acks)
		p.mu.Lock()
		p.threshold = threshold
		p.mu.Unlock()
		if _, err := p.sp.GC(ctx, threshold); err != nil {
			return err
		}
		if !p.sp.Stats().Warn {
			return nil
		}
		if !p.releaseLaggard() {
			// The spool is too large and no peer is behind another one. A
			// runtime with a single peer that does not apply the chain holds
			// the chain back: the chain is of no use to it and the space is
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
				if _, err := p.sp.GC(ctx, end); err != nil {
					return err
				}
			}
			return nil
		}
	}
}

// neverHadPeer reports that no peer ever connected to the source.
//
// The peers of the spool are the ones that consumed the chain before the
// runtime started, the peers of the protocol are the ones that showed up
// since. A source that never had a peer has no backup to keep: the segments
// of the spool are of no use to anyone.
//
// A full peer does not consume the chain: it is not a peer that holds the
// chain back and the runtime stays idle for it.
//
// A peer that is on the line but that did not finish its handshake is not
// known yet: the collection may take the segments it is about to ask for. It
// has no baseline then: it takes a snapshot of the primary database.
func (p *Peer) neverHadPeer(acks []spool.PeerAck) bool {
	if len(acks) > 0 {
		return false
	}
	if !p.isIdle() {
		// The runtime had a peer: the chain of the segments belongs to it.
		return false
	}
	for _, ack := range p.proto.PeerAcks() {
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
	_, err = p.sp.Collect(ctx)
	return err
}

// checkBaseline clears the demand for a new baseline when the peers applied
// the increments of the chain of the spool.
//
// The chain of the spool was reset: the peers have to take a new snapshot.
// The demand is over when they apply the increments that follow the new
// baseline.
func (p *Peer) checkBaseline() {
	seq := p.proto.AppliedSeq()
	p.mu.Lock()
	defer p.mu.Unlock()
	if seq == p.appliedSeen {
		return
	}
	p.appliedSeen = seq
	if seq > 0 {
		p.snapshotRequired = false
		p.snapshotReason = ""
	}
}

// storeAcks writes the acknowledgements of the peers into the spool.
//
// The acknowledgement of a peer is written after the peer applied and
// persisted the segments up to that sequence number.
//
// The acknowledgement of a peer that belongs to another generation of the
// chain is not written: the number of the old chain says nothing about the
// segments of the new one and it may not be used to collect them.
//
// The acknowledgement of a full peer is not written either: the peer does
// not consume the chain and a runtime that only had full peers stays idle
// when it starts again.
func (p *Peer) storeAcks(ctx context.Context) error {
	epoch := p.sp.Epoch()
	for _, ack := range p.proto.PeerAcks() {
		if ack.Mode == protocol.ModeFull {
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
		if err := p.sp.SetPeerAck(ctx, ack.ID, ack.Seq); err != nil {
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
// A peer whose acknowledgement belongs to another generation of the chain
// counts as zero: it has to acknowledge the chain of the source again.
//
// The threshold never names a sequence number that no peer acknowledged: the
// segments at the end of the chain are needed by the peers that are on the
// line. Every peer that is released is an exception: the chain belongs to
// nobody then and the end of the chain may be collected.
func (p *Peer) gcThreshold(acks []spool.PeerAck) uint64 {
	epoch := p.sp.Epoch()
	min := uint64(math.MaxUint64)
	for _, a := range acks {
		if p.isReleased(a.ID) {
			continue
		}
		if seq := effectiveSeq(a.Epoch, a.Seq, epoch); seq < min {
			min = seq
		}
	}
	if min == math.MaxUint64 {
		if len(acks) == 0 {
			// No peer acknowledged anything yet: the segments of the chain
			// are the data the peers that connect need.
			return 0
		}
		// Every peer was released: the threshold is the end of the chain.
		// The segments of the chain are of no use to the peers any more,
		// a peer that comes back finds the gap and takes a new baseline.
		end, err := p.durableSeq()
		if err != nil {
			return 0
		}
		return end
	}
	return min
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
// chain counts as zero.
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
		if seq := effectiveSeq(a.Epoch, a.Seq, epoch); seq > ref {
			ref = seq
		}
	}
	var laggard string
	lag := uint64(math.MaxUint64)
	for _, a := range acks {
		if _, ok := p.released[a.ID]; ok {
			continue
		}
		seq := effectiveSeq(a.Epoch, a.Seq, epoch)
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
// chain before the chain is of no use to it.
const stuckThreshold = 5 * time.Second

// singlePeerStuck reports that the runtime has a single peer that does not
// apply the chain.
//
// The peer has been on the line for a while and it did not acknowledge
// anything: it is gone or it is stuck. The chain of the segments is of no use
// to it and the space of the spool is free again.
func (p *Peer) singlePeerStuck() bool {
	acks, err := p.sp.PeerAcks()
	if err != nil || len(acks) != 1 {
		return false
	}
	a := acks[0]
	if a.Seq != 0 {
		// The peer applies the chain.
		return false
	}
	return time.Since(a.UpdatedAt) > stuckThreshold
}

// rejoinCaughtUp releases the hold of the peers that caught up.
//
// A peer that was released and that acknowledged the sequence number of the
// chain again holds the threshold back.
func (p *Peer) rejoinCaughtUp() {
	acks, err := p.sp.PeerAcks()
	if err != nil {
		return
	}
	epoch := p.sp.Epoch()
	max := uint64(0)
	for _, a := range acks {
		if seq := effectiveSeq(a.Epoch, a.Seq, epoch); seq > max {
			max = seq
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range acks {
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
