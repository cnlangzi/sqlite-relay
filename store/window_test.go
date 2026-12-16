package store

import (
	"context"
	"io"
	"math"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
)

// TestTheFirstWindowHoldsNoRate checks that the statistics of a store that
// was read once report no rate.
//
// The window is not established before the second sample: there is no span
// the rates could be measured over.
func TestTheFirstWindowHoldsNoRate(t *testing.T) {
	st, _ := newTestStore(t)

	got := st.Stats()

	if got.Interval != 0 {
		t.Errorf("the window covers %v, want no time", got.Interval)
	}
	if got.TransactionRate != 0 {
		t.Errorf("the transaction rate is %v, want none", got.TransactionRate)
	}
	if got.TransactionPeak != 0 {
		t.Errorf("the transaction peak is %v, want none", got.TransactionPeak)
	}
	if got.OpRate != 0 {
		t.Errorf("the operation rate is %v, want none", got.OpRate)
	}
	if got.OpPeak != 0 {
		t.Errorf("the operation peak is %v, want none", got.OpPeak)
	}
	if got.ReadRate != 0 {
		t.Errorf("the read rate is %v, want none", got.ReadRate)
	}
	if got.ReadPeak != 0 {
		t.Errorf("the read peak is %v, want none", got.ReadPeak)
	}
	if got.WriteLatency != (LatencyStats{}) {
		t.Errorf("the snapshot holds the latencies of the writes %+v, want none", got.WriteLatency)
	}
	if got.ReadLatency != (LatencyStats{}) {
		t.Errorf("the snapshot holds the latencies of the reads %+v, want none", got.ReadLatency)
	}
}

// TestTheStatsRateTheWindow checks that the rates of the snapshot hold the
// events of the window.
func TestTheStatsRateTheWindow(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	// The baseline: the window starts here.
	base := st.Stats()

	// Two write transactions and three queries.
	for range 2 {
		writeOne(t, st)
	}
	for range 3 {
		rows, err := st.Query(ctx, "SELECT count(*) FROM t")
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("close the rows: %v", err)
		}
	}

	// The window holds the span between the two samples.
	time.Sleep(1100 * time.Millisecond)
	got := st.Stats()

	if got.Transactions-base.Transactions != 2 {
		t.Errorf("the window holds %d write transactions, want 2", got.Transactions-base.Transactions)
	}
	if got.Reads-base.Reads != 3 {
		t.Errorf("the window holds %d queries, want 3", got.Reads-base.Reads)
	}
	if got.Interval < time.Second {
		t.Errorf("the window covers %v, want at least a second", got.Interval)
	}
	if n := got.TransactionRate * got.Interval.Seconds(); math.Abs(n-2) > 0.001 {
		t.Errorf("the window holds %v write transactions per second, want 2", n)
	}
	if n := got.ReadRate * got.Interval.Seconds(); math.Abs(n-3) > 0.001 {
		t.Errorf("the window holds %v queries per second, want 3", n)
	}
}

// TestTheStatsHoldThePeakOfTheWindow checks that the peak of the snapshot is
// the highest rate the window saw.
//
// The window holds a burst of writes and a lull after it: the peak is above
// the average of the window.
func TestTheStatsHoldThePeakOfTheWindow(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)

	// The window starts here.
	st.Stats()

	// A burst of write transactions.
	for range 5 {
		writeOne(t, st)
	}
	time.Sleep(1100 * time.Millisecond)
	st.Stats()

	// A lull: a single write transaction.
	writeOne(t, st)
	time.Sleep(1100 * time.Millisecond)

	got := st.Stats()

	if n := got.TransactionRate * got.Interval.Seconds(); math.Abs(n-6) > 0.001 {
		t.Errorf("the window holds %v write transactions, want 6", n)
	}
	if got.TransactionPeak <= got.TransactionRate {
		t.Errorf("the peak %v is not above the average %v of the window", got.TransactionPeak, got.TransactionRate)
	}
}

// TestTheStatsHoldTheLatenciesOfTheWrites checks that the snapshot holds the
// percentiles of the write operations of the window.
//
// A write that takes a while is the tail of the window.
func TestTheStatsHoldTheLatenciesOfTheWrites(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)

	// The window starts here.
	st.Stats()

	writeOne(t, st)
	slowWrite(t, st, 200*time.Millisecond)

	got := st.Stats()

	if got.WriteLatency.Count != 2 {
		t.Errorf("the window holds %d write operations, want 2", got.WriteLatency.Count)
	}
	if got.WriteLatency.P99 < 100*time.Millisecond {
		t.Errorf("the 99th percentile of the writes is %v, want the slow one", got.WriteLatency.P99)
	}
	if got.WriteLatency.Max < 200*time.Millisecond {
		t.Errorf("the slowest write took %v, want at least 200ms", got.WriteLatency.Max)
	}
	if got.WriteLatency.P50 > got.WriteLatency.P99 {
		t.Errorf("the median %v of the writes is above their 99th percentile %v",
			got.WriteLatency.P50, got.WriteLatency.P99)
	}
}

// TestTheStatsHoldTheLatenciesOfTheReads checks that the snapshot holds the
// percentiles of the queries of the window.
//
// A query that takes a while is the tail of the window.
func TestTheStatsHoldTheLatenciesOfTheReads(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)
	ctx := context.Background()

	// The window starts here.
	st.Stats()

	rows, err := st.Query(ctx, "SELECT count(*) FROM t")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	start := time.Now()
	rows, err = st.Query(ctx, slowQuery)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}
	took := time.Since(start)

	got := st.Stats()

	if got.ReadLatency.Count != 2 {
		t.Errorf("the window holds %d queries, want 2", got.ReadLatency.Count)
	}
	if got.ReadLatency.Max < took/2 {
		t.Errorf("the slowest query took %v in the statistics, want about %v", got.ReadLatency.Max, took)
	}
	if got.ReadLatency.Max > took {
		t.Errorf("the slowest query took %v in the statistics, want at most %v", got.ReadLatency.Max, took)
	}
	if got.ReadLatency.P99 <= got.ReadLatency.P50 {
		t.Errorf("the 99th percentile of the queries is %v, want the slow one above the median %v",
			got.ReadLatency.P99, got.ReadLatency.P50)
	}
}

// TestTheSlowLogHoldsTheMaximumOfTheWindow checks that the maximum of the
// log of the slow statements is the one of the window.
//
// A slow statement that fell out of the window does not pin the maximum. The
// counters of the log stay counters of the whole life of the store.
func TestTheSlowLogHoldsTheMaximumOfTheWindow(t *testing.T) {
	st, _ := newTestStore(t, WithSlowLog(time.Millisecond, io.Discard))
	createTableWithThePool(t, st)
	ctx := context.Background()

	// The window starts here.
	st.Stats()

	rows, err := st.Query(ctx, slowQuery)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close the rows: %v", err)
	}

	first := st.Stats().Slow
	if first.Max <= 0 {
		t.Fatalf("the log holds no maximum, want the one of the slow statement")
	}

	// The window slides: the slow statement falls out of it.
	for range statsWindow + 1 {
		st.Stats()
	}

	got := st.Stats().Slow
	if got.Max != 0 {
		t.Errorf("the log holds the maximum %v of a statement that is not in the window", got.Max)
	}
	if got.Count < first.Count {
		t.Errorf("the log counted %d slow statements, want at least %d", got.Count, first.Count)
	}
}

// TestTheStatsDoNotHoldAPeakOfAMoment checks that the peak of the window is
// not the rate of a moment.
//
// Two samples that happen right after each other say nothing about the
// throughput of the business: the pair would report millions of events per
// second.
func TestTheStatsDoNotHoldAPeakOfAMoment(t *testing.T) {
	st, _ := newTestStore(t)
	createTableWithThePool(t, st)

	// The window takes its resolution from the samples that are regular.
	at := time.Now().Add(-400 * time.Millisecond)
	for range 3 {
		st.sampleLocked(at, batch.Stats{}, 0)
		at = at.Add(100 * time.Millisecond)
	}

	// Two samples that happen right after each other: a transaction lands
	// between them.
	st.sampleLocked(at, batch.Stats{Batches: 1}, 0)
	st.sampleLocked(at.Add(time.Microsecond), batch.Stats{Batches: 2}, 0)

	got := st.samples.window()
	if got.transactionPeak > 1000 {
		t.Errorf("the peak is %v per second, want the rate of the window", got.transactionPeak)
	}
}
