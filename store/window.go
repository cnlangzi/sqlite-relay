package store

import (
	"time"
)

// statsWindow is the number of the samples the window of the rates holds.
//
// The samples are taken when the caller reads the statistics: the window
// covers the span of the last sixty samples. The caller decides how often it
// reads the statistics and with it how long the window is.
const statsWindow = 60

// sample is a snapshot of the counters of the store.
//
// The counters are cumulative: the window takes the difference of the oldest
// sample and the newest one.
type sample struct {
	// at is the time the sample was taken.
	at time.Time
	// transactions is the number of the write transactions.
	transactions uint64
	// ops is the number of the write operations.
	ops uint64
	// queries is the number of the queries.
	queries uint64
	// writeBuckets holds the counts of the buckets of the write latencies.
	writeBuckets [latencyBuckets]uint64
	// readBuckets holds the counts of the buckets of the query latencies.
	readBuckets [latencyBuckets]uint64
	// writeMax is the largest latency of a write since the sample before.
	writeMax time.Duration
	// readMax is the largest latency of a query since the sample before.
	readMax time.Duration
	// slowMax is the largest duration of a slow statement since the sample
	// before.
	slowMax time.Duration
}

// samples holds the samples of the window.
//
// The samples are taken when the caller reads the statistics: the buffer is a
// ring, the oldest sample falls out of it when the window is full.
type samples struct {
	// buf holds the samples of the window.
	buf [statsWindow]sample
	// next is the place the next sample goes.
	next int
	// count is the number of the samples that were taken.
	count int
}

// add puts a sample into the buffer.
//
// The caller holds the lock of the sampling.
func (s *samples) add(sample sample) {
	s.buf[s.next] = sample
	s.next = (s.next + 1) % len(s.buf)
	if s.count < len(s.buf) {
		s.count++
	}
}

// at returns the sample that is n places back from the newest one.
//
// The caller holds the lock of the sampling.
func (s *samples) at(n int) sample {
	return s.buf[(s.next-1-n+len(s.buf))%len(s.buf)]
}

// windowStats holds the numbers of the window of the statistics.
type windowStats struct {
	// interval is the span the window covers.
	interval time.Duration
	// transactions is the number of the write transactions of the window per
	// second.
	transactions float64
	// transactionPeak is the highest number of write transactions per second
	// the window saw.
	transactionPeak float64
	// ops is the number of the write operations of the window per second.
	ops float64
	// opPeak is the highest number of write operations per second the window
	// saw.
	opPeak float64
	// queries is the number of the queries of the window per second.
	queries float64
	// queryPeak is the highest number of queries per second the window saw.
	queryPeak float64
	// writeLatency holds the percentiles of the write operations.
	writeLatency LatencyStats
	// readLatency holds the percentiles of the queries.
	readLatency LatencyStats
	// slowMax is the time the slowest statement of the window took.
	slowMax time.Duration
}

// window returns the numbers of the window.
//
// The caller holds the lock of the sampling.
//
// The window is not established until the second sample: the rates, the peaks
// and the percentiles of a window that is not established yet are zero.
func (s *samples) window() windowStats {
	if s.count < 2 {
		return windowStats{}
	}
	oldest := s.at(s.count - 1)
	newest := s.at(0)
	interval := newest.at.Sub(oldest.at)

	w := windowStats{
		interval:     interval,
		transactions: perSecond(newest.transactions-oldest.transactions, interval),
		ops:          perSecond(newest.ops-oldest.ops, interval),
		queries:      perSecond(newest.queries-oldest.queries, interval),
	}

	// The peak is the highest rate between two samples of the window.
	//
	// The resolution of the window is the span a pair of the samples covers
	// on average. A pair that is much shorter than the resolution says
	// nothing about the throughput of the business: two reads of the
	// statistics that happen right after each other would report a rate of
	// millions per second. The pair is measured over the resolution.
	resolution := interval / time.Duration(s.count-1) / 2
	for i := s.count - 1; i > 0; i-- {
		prev := s.at(i)
		cur := s.at(i - 1)
		elapsed := cur.at.Sub(prev.at)
		if elapsed < resolution {
			elapsed = resolution
		}
		w.transactionPeak = max(w.transactionPeak, perSecond(cur.transactions-prev.transactions, elapsed))
		w.opPeak = max(w.opPeak, perSecond(cur.ops-prev.ops, elapsed))
		w.queryPeak = max(w.queryPeak, perSecond(cur.queries-prev.queries, elapsed))
	}

	// The largest latency of the window belongs to the samples that cover
	// it: the oldest sample of the window holds the latencies that came
	// before the window.
	var writeMax, readMax, slowMax time.Duration
	for i := 0; i < s.count-1; i++ {
		cur := s.at(i)
		writeMax = max(writeMax, cur.writeMax)
		readMax = max(readMax, cur.readMax)
		slowMax = max(slowMax, cur.slowMax)
	}
	w.writeLatency = latencyStats(diffBuckets(newest.writeBuckets, oldest.writeBuckets), writeMax)
	w.readLatency = latencyStats(diffBuckets(newest.readBuckets, oldest.readBuckets), readMax)
	w.slowMax = slowMax
	return w
}

// diffBuckets returns the counts the window added to the buckets.
//
// The counts of the histogram are cumulative: the window holds the
// difference of the oldest sample and the newest one.
func diffBuckets(newest, oldest [latencyBuckets]uint64) [latencyBuckets]uint64 {
	var out [latencyBuckets]uint64
	for i := range newest {
		out[i] = newest[i] - oldest[i]
	}
	return out
}

// perSecond returns the number of the events of a window per second.
func perSecond(n uint64, window time.Duration) float64 {
	if window <= 0 {
		return 0
	}
	return float64(n) / window.Seconds()
}
