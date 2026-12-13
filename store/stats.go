package store

import (
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/driver"
)

// statsInterval is the length of the window the rates are measured over.
//
// The window is sampled lazily: the rates are recomputed when the caller
// reads the statistics and the window is full.
const statsInterval = time.Second

// Stats is a snapshot of the state of the store.
//
// The snapshot is a copy of the counters of the store, of the driver and of
// the log of the slow statements. It holds no handle of the store and it
// changes nothing.
type Stats struct {
	// Uptime is the time since the store was opened.
	Uptime time.Duration
	// Writes is the number of the write transactions the writer dispatched.
	Writes uint64
	// Reads is the number of the queries the business ran on the read pool.
	Reads uint64
	// WriteRate is the number of the write transactions of the window per
	// second.
	WriteRate float64
	// ReadRate is the number of the queries of the window per second.
	ReadRate float64
	// Interval is the length of the window the rates were measured over.
	Interval time.Duration
	// Batch is the state of the batch writer.
	Batch batch.Stats
	// Driver is the state of the driver of the primary database.
	Driver driver.Stats
	// Slow is the state of the log of the slow statements.
	Slow SlowStats
}

// SlowStats is a snapshot of the counters of the log of the slow statements.
type SlowStats struct {
	// Count is the number of the statements that took longer than the
	// threshold.
	Count uint64
	// Dropped is the number of the statements that did not reach the log:
	// the queue of the log could not take them.
	Dropped uint64
	// Max is the time the slowest of the statements took.
	Max time.Duration
}

// Stats returns a snapshot of the state of the store.
//
// The snapshot is read only: it writes no file and it does not hold the
// business back. The state of the driver is read out of the write-ahead log
// of the primary database, so the call reads the disk.
//
// The rates are sampled lazily: they are recomputed when the window of a
// second is full, so that the store does no work when nobody reads them and
// that the callers that read them see the same rate until the window is
// over.
//
// The snapshot of a store that is closed holds the counters the store had
// when it closed. The fields of the driver that are read out of the log are
// empty, because the driver cannot read the log anymore.
func (s *Store) Stats() Stats {
	// The counters are read under the lock of the sampling: the counters of
	// the snapshot and the rates of the window belong to the same instant,
	// and the deltas of the window cannot go back.
	s.statsMu.Lock()
	batchStats := s.writer.Stats()
	reads := s.reads.Load()
	now := time.Now()
	writeRate, readRate, interval := s.sampleLocked(now, batchStats.Batches, reads)
	s.statsMu.Unlock()

	return Stats{
		Uptime:    now.Sub(s.openedAt),
		Writes:    batchStats.Batches,
		Reads:     reads,
		WriteRate: writeRate,
		ReadRate:  readRate,
		Interval:  interval,
		Batch:     batchStats,
		Driver:    s.drv.Stats(),
		Slow:      s.slow.slowStats(),
	}
}

// sampleLocked returns the rates of the window and the length of the window.
//
// The caller holds the lock of the sampling.
//
// The window is lazy: the rates are recomputed only when the window is
// full. The first sample covers the time the store has been open.
func (s *Store) sampleLocked(now time.Time, writes, reads uint64) (writeRate, readRate float64, interval time.Duration) {
	if s.lastSample.IsZero() {
		s.lastSample = now
		s.lastWrites = writes
		s.lastReads = reads
		s.interval = now.Sub(s.openedAt)
		s.writeRate = perSecond(writes, s.interval)
		s.readRate = perSecond(reads, s.interval)
		return s.writeRate, s.readRate, s.interval
	}

	elapsed := now.Sub(s.lastSample)
	if elapsed < statsInterval {
		// The window is not full: the rate of the last sample stands.
		return s.writeRate, s.readRate, s.interval
	}

	deltaWrites := writes - s.lastWrites
	deltaReads := reads - s.lastReads
	s.lastSample = now
	s.lastWrites = writes
	s.lastReads = reads
	s.interval = elapsed
	s.writeRate = perSecond(deltaWrites, elapsed)
	s.readRate = perSecond(deltaReads, elapsed)
	return s.writeRate, s.readRate, s.interval
}

// perSecond returns the number of the events of a window per second.
func perSecond(n uint64, window time.Duration) float64 {
	if window <= 0 {
		return 0
	}
	return float64(n) / window.Seconds()
}

// slowStats returns the counters of the log of the slow statements.
//
// A store without the log holds no counters: the snapshot of the slow
// statements is the zero value.
func (l *slowLog) slowStats() SlowStats {
	if l == nil {
		return SlowStats{}
	}
	return SlowStats{
		Count:   l.count.Load(),
		Dropped: l.dropped.Load(),
		Max:     time.Duration(l.max.Load()),
	}
}
