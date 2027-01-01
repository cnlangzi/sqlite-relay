package source

import (
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// incrementRateWindow is the width of the sliding window of the rate of the
// increments a peer applies.
const incrementRateWindow = 10 * time.Second

// incrementSample is one sample of the bytes a peer applied.
type incrementSample struct {
	at    time.Time
	total int64
}

// incrementWindow holds the samples of the bytes a peer applied over time.
type incrementWindow struct {
	epoch   uint64
	samples []incrementSample
}

// reset starts the window at the time with the total number of bytes that
// were already applied.
func (w *incrementWindow) reset(at time.Time, epoch uint64, total int64) {
	w.epoch = epoch
	w.samples = append(w.samples[:0], incrementSample{at: at, total: total})
}

// add records the total number of bytes applied at the time.
func (w *incrementWindow) add(at time.Time, total int64) {
	w.samples = append(w.samples, incrementSample{at: at, total: total})
	w.prune(at)
}

// prune forgets the samples that are older than the window. The last sample
// before the window is kept: it is the base of the rate of the window.
func (w *incrementWindow) prune(now time.Time) {
	cutoff := now.Add(-incrementRateWindow)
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
func (w *incrementWindow) rate(now time.Time) float64 {
	if len(w.samples) < 2 {
		return 0
	}
	w.prune(now)
	cutoff := now.Add(-incrementRateWindow)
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

// incrementETA returns the time the remaining bytes need at the rate of the
// window.
func incrementETA(remaining int64, rate float64) time.Duration {
	if rate <= 0 || remaining <= 0 {
		return 0
	}
	return time.Duration(float64(remaining) / rate * float64(time.Second))
}

// appliedBytes returns the bytes of the published segments the peer with the
// given sequence number applied.
func appliedBytes(segs []spool.SegmentRef, seq uint64) int64 {
	var bytes int64
	for _, seg := range segs {
		if seg.SeqEnd <= seq {
			bytes += seg.Bytes
		}
	}
	return bytes
}

// sampleIncrementsLocked records the applied bytes of the peers.
//
// The caller holds the lock of the runtime.
func (p *Peer) sampleIncrementsLocked(acks []protocol.PeerAck, epoch uint64, segs []spool.SegmentRef, now time.Time) {
	for _, a := range acks {
		if a.Mode == protocol.ModeFull || p.disabledLocked(a.ID) {
			delete(p.increments, a.ID)
			continue
		}
		total := appliedBytes(segs, effectiveSeq(a.Epoch, a.Seq, epoch))
		w, ok := p.increments[a.ID]
		if !ok {
			w = &incrementWindow{}
			p.increments[a.ID] = w
		}
		if w.epoch != epoch {
			w.reset(now, epoch, total)
			continue
		}
		w.add(now, total)
	}
}

// noteIncrement adds the rate and the ETA of the peer to its statistics.
func (p *Peer) noteIncrement(st *PeerStat, epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.disabledLocked(st.ID) {
		return
	}
	w, ok := p.increments[st.ID]
	if !ok || w.epoch != epoch {
		return
	}
	rate := w.rate(time.Now())
	if rate <= 0 {
		return
	}
	st.IncrementRate = rate
	st.IncrementETA = incrementETA(st.UnackedBytes, rate)
}
