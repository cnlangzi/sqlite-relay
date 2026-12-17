package store

import (
	"math"
	"sync/atomic"
	"time"
)

// The bounds of the buckets of the histogram of the latencies.
//
// The buckets are logarithmic: the bound of a bucket is at most ten times the
// bound of the one before it. The latencies that are longer than the last
// bound fall into the overflow bucket.
var latencyBounds = [...]time.Duration{
	10 * time.Microsecond,
	50 * time.Microsecond,
	100 * time.Microsecond,
	250 * time.Microsecond,
	500 * time.Microsecond,
	time.Millisecond,
	2 * time.Millisecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
}

// latencyBuckets is the number of the buckets of the histogram: the buckets
// of the bounds and the one that holds the latencies that are longer than the
// last bound.
const latencyBuckets = len(latencyBounds) + 1

// maxCounter holds the largest value that was seen.
//
// The counter is moved with a compare-and-swap: two observers that run at
// the same time cannot lose the larger value.
type maxCounter struct {
	// value is the largest value, in nanoseconds.
	value atomic.Int64
}

// set records a value when it is greater than the one the counter holds.
func (m *maxCounter) set(v int64) {
	for {
		old := m.value.Load()
		if v <= old || m.value.CompareAndSwap(old, v) {
			return
		}
	}
}

// take returns the value of the counter and resets it.
func (m *maxCounter) take() int64 {
	return m.value.Swap(0)
}

// histogram counts the latencies of the operations of the business.
//
// The counts are cumulative: they are never reset. The window of the
// statistics takes the difference of the oldest sample and the newest one.
//
// The histogram is written on the path of the business: it holds no lock.
type histogram struct {
	// buckets counts the latencies of every bucket.
	buckets [latencyBuckets]atomic.Uint64
	// max is the largest latency since the last snapshot.
	max maxCounter
}

// observe counts a latency.
func (h *histogram) observe(d time.Duration) {
	h.buckets[bucketOf(d)].Add(1)
	h.max.set(int64(d))
}

// snapshot returns the counts of the buckets and the largest latency since
// the snapshot before.
//
// The largest latency is taken out of the histogram: the snapshot after it
// holds the latencies that came after this one.
func (h *histogram) snapshot() (counts [latencyBuckets]uint64, max time.Duration) {
	for i := range h.buckets {
		counts[i] = h.buckets[i].Load()
	}
	return counts, time.Duration(h.max.take())
}

// bucketOf returns the bucket a latency belongs to.
//
// The bucket of a latency is the one of the first bound that holds it: the
// bound of a bucket is the largest latency it holds.
func bucketOf(d time.Duration) int {
	for i, bound := range latencyBounds {
		if d <= bound {
			return i
		}
	}
	return latencyBuckets - 1
}

// latencyStats returns the percentiles of the latencies of a window.
//
// The percentile is the bound of the bucket the count of the window crosses
// it in: the histogram knows the buckets the latencies are in and not the
// latencies themselves. The latencies that are longer than the last bound of
// the histogram are reported as the last bound.
func latencyStats(counts [latencyBuckets]uint64, max time.Duration) LatencyStats {
	var total uint64
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return LatencyStats{Max: max}
	}
	return LatencyStats{
		Count: total,
		P50:   percentile(counts, total, 0.50),
		P95:   percentile(counts, total, 0.95),
		P99:   percentile(counts, total, 0.99),
		Max:   max,
	}
}

// percentile returns the latency the given part of the operations of a window
// is under.
func percentile(counts [latencyBuckets]uint64, total uint64, part float64) time.Duration {
	target := uint64(math.Ceil(part * float64(total)))
	var sum uint64
	for i, c := range counts {
		sum += c
		if sum >= target {
			return boundOf(i)
		}
	}
	return boundOf(latencyBuckets - 1)
}

// boundOf returns the largest latency a bucket holds.
func boundOf(bucket int) time.Duration {
	if bucket >= len(latencyBounds) {
		// The overflow bucket holds the latencies that are longer than the
		// last bound: the bound of the bucket is the last one.
		return latencyBounds[len(latencyBounds)-1]
	}
	return latencyBounds[bucket]
}
