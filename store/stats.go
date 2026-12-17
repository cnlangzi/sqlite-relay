package store

import (
	"database/sql"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/driver"
)

// Stats is a snapshot of the state of the store.
//
// The snapshot is a copy of the counters of the store, of the driver and of
// the log of the slow statements. It holds no handle of the store and it
// changes nothing.
//
// The throughput is reported in three ways: the write transactions the writer
// dispatched, the write operations the business ran and the queries it ran on
// the read pool. The transactions are the product of the merging of the
// writer, the operations are the load of the business.
//
// The rates and the peaks are measured over the window of the statistics: the
// span the last sixty samples cover. The samples are taken when the caller
// reads the statistics, so the resolution of the window is the frequency of
// the caller.
type Stats struct {
	// Uptime is the time since the store was opened.
	Uptime time.Duration
	// Transactions is the number of the write transactions the writer
	// dispatched.
	Transactions uint64
	// TransactionRate is the number of the write transactions of the window
	// per second.
	TransactionRate float64
	// TransactionPeak is the highest number of write transactions per second
	// the window saw.
	TransactionPeak float64

	// Ops is the number of the write operations the business ran.
	Ops uint64
	// OpRate is the number of the write operations of the window per second.
	OpRate float64
	// OpPeak is the highest number of write operations per second the window
	// saw.
	OpPeak float64

	// Reads is the number of the queries the business ran on the read pool.
	Reads uint64
	// ReadRate is the number of the queries of the window per second.
	ReadRate float64
	// ReadPeak is the highest number of queries per second the window saw.
	ReadPeak float64

	// Interval is the span the rates and the peaks cover. It is zero while
	// the window is not established yet.
	Interval time.Duration

	// WriteLatency holds the percentiles of the write operations of the
	// window.
	WriteLatency LatencyStats
	// ReadLatency holds the percentiles of the queries of the window.
	ReadLatency LatencyStats

	// Batch is the state of the batch writer.
	Batch batch.Stats
	// Driver is the state of the driver of the primary database.
	Driver driver.Stats
	// Slow is the state of the log of the slow statements.
	Slow SlowStats
	// ReadPool holds the statistics of the read pool.
	ReadPool sql.DBStats
}

// LatencyStats holds the percentiles of the latencies of a window.
//
// The percentiles are the bounds of the buckets the latencies are in: the
// histogram knows the buckets and not the latencies themselves.
type LatencyStats struct {
	// Count is the number of the operations of the window.
	Count uint64
	// P50 is the median latency of the window.
	P50 time.Duration
	// P95 is the latency the 95 percent of the operations of the window are
	// under.
	P95 time.Duration
	// P99 is the latency the 99 percent of the operations of the window are
	// under.
	P99 time.Duration
	// Max is the largest latency of the window.
	Max time.Duration
}

// SlowStats is a snapshot of the counters of the log of the slow statements.
type SlowStats struct {
	// Count is the number of the statements that took longer than the
	// threshold.
	Count uint64
	// Dropped is the number of the statements that did not reach the log:
	// the queue of the log could not take them.
	Dropped uint64
	// Max is the time the slowest statement of the window took.
	Max time.Duration
}

// Stats returns a snapshot of the state of the store.
//
// The snapshot is read only: it writes no file and it does not hold the
// business back. The state of the driver comes out of the cache of the
// driver: the call runs no pragma and takes no lock of the capture.
//
// The rates, the peaks and the percentiles are measured over the window of
// the statistics: the span the last sixty samples cover. The samples are
// taken when the caller reads the statistics, so the store does no work when
// nobody reads them.
//
// The snapshot of a store that is closed holds the counters the store had
// when it closed. The state of the driver is the one it had when it closed:
// the driver reads no log anymore.
func (s *Store) Stats() Stats {
	// The counters are read under the lock of the sampling: the counters of
	// the snapshot and the rates of the window belong to the same instant,
	// and the deltas of the window cannot go back.
	s.statsMu.Lock()
	batchStats := s.writer.Stats()
	reads := s.reads.Load()
	now := time.Now()
	window := s.sampleLocked(now, batchStats, reads)
	s.statsMu.Unlock()

	return Stats{
		Uptime:          now.Sub(s.openedAt),
		Transactions:    batchStats.Batches,
		TransactionRate: window.transactions,
		TransactionPeak: window.transactionPeak,
		Ops:             batchStats.Ops,
		OpRate:          window.ops,
		OpPeak:          window.opPeak,
		Reads:           reads,
		ReadRate:        window.queries,
		ReadPeak:        window.queryPeak,
		Interval:        window.interval,
		WriteLatency:    window.writeLatency,
		ReadLatency:     window.readLatency,
		Batch:           batchStats,
		Driver:          s.drv.Stats(),
		Slow:            s.slow.slowStats(window.slowMax),
		ReadPool:        s.read.Stats(),
	}
}

// sampleLocked takes a sample of the counters of the store and returns the
// numbers of the window.
//
// The caller holds the lock of the sampling.
func (s *Store) sampleLocked(now time.Time, batchStats batch.Stats, reads uint64) windowStats {
	writeBuckets, writeMax := s.writeLatency.snapshot()
	readBuckets, readMax := s.readLatency.snapshot()
	s.samples.add(sample{
		at:           now,
		transactions: batchStats.Batches,
		ops:          batchStats.Ops,
		queries:      reads,
		writeBuckets: writeBuckets,
		readBuckets:  readBuckets,
		writeMax:     writeMax,
		readMax:      readMax,
		slowMax:      s.slow.takeMax(),
	})
	return s.samples.window()
}
