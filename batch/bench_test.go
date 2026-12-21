package batch_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/driver"
)

// benchDriver opens a driver for a benchmark.
//
// The background work of the driver is switched off, so that the benchmark
// measures what it says it measures.
func benchDriver(b *testing.B) (*driver.Driver, *sql.DB, string) {
	b.Helper()
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.db")
	d, err := driver.Open(context.Background(),
		driver.WithDSN(path+"?_journal_mode=WAL"),
		driver.WithScanInterval(time.Hour),
	)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { d.Close() })
	db := sql.OpenDB(d.Connector())
	b.Cleanup(func() { db.Close() })
	if _, err := db.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		b.Fatalf("create table: %v", err)
	}
	return d, db, path
}

// benchBatch measures the writer that batches the operations.
//
// Every operation of a batch is one insert, the same work the commit
// benchmark of the driver does in a transaction of its own.
func benchBatch(b *testing.B, opts ...batch.Option) {
	_, db, path := benchDriver(b)
	w, err := batch.New(db, opts...)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer w.Close()

	ctx := context.Background()
	action := func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	}

	tickets := make([]*batch.Ticket, 0, b.N)
	b.ResetTimer()
	for range b.N {
		ticket, err := w.Exec(ctx, action)
		if err != nil {
			b.Fatalf("exec: %v", err)
		}
		tickets = append(tickets, ticket)
	}
	var dropped int
	for _, ticket := range tickets {
		// An operation that did not run is not a failure of the benchmark:
		// the batch ran out of time and the caller has to submit it again.
		if err := ticket.Await(ctx); err != nil {
			dropped++
		}
	}
	b.StopTimer()

	// The batches are the transactions of the write-ahead log. The driver
	// captures one transaction per batch.
	stats := w.Stats()
	b.ReportMetric(float64(stats.Batches)/b.Elapsed().Seconds(), "tx/s")
	b.ReportMetric(float64(stats.Ops)/b.Elapsed().Seconds(), "ops/s")
	b.ReportMetric(float64(dropped)/float64(b.N), "dropped/op")
	if info, err := os.Stat(path + "-wal"); err == nil {
		b.ReportMetric(float64(info.Size())/float64(stats.Batches), "wal-B/tx")
		b.ReportMetric(float64(info.Size())/float64(stats.Ops), "wal-B/op")
	}
}

// BenchmarkBatchCommit measures the throughput of the writer for different
// sizes of a batch and for different numbers of concurrent callers.
func BenchmarkBatchCommit(b *testing.B) {
	for _, maxBatch := range []int{1, 16, 64, 128, 512} {
		b.Run(fmt.Sprintf("maxbatch-%d", maxBatch), func(b *testing.B) {
			benchBatch(b, batch.WithMaxBatchSize(maxBatch))
		})
	}
	for _, n := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("concurrency-%d", n), func(b *testing.B) {
			benchBatchConcurrent(b, n)
		})
	}
}

// benchBatchConcurrent measures the writer with n callers that each wait
// for the commit of their action.
func benchBatchConcurrent(b *testing.B, n int) {
	_, db, _ := benchDriver(b)
	w, err := batch.New(db)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer w.Close()

	ctx := context.Background()
	action := func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	}

	b.ResetTimer()
	var wg sync.WaitGroup
	wg.Add(n)
	ops := b.N
	for range n {
		go func() {
			defer wg.Done()
			for range ops {
				ticket, err := w.Exec(ctx, action)
				if err != nil {
					b.Errorf("exec: %v", err)
					return
				}
				if err := ticket.Await(ctx); err != nil {
					b.Errorf("await: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()

	stats := w.Stats()
	elapsed := b.Elapsed().Seconds()
	b.ReportMetric(float64(stats.Ops)/elapsed, "ops/s")
	b.ReportMetric(float64(stats.Batches)/elapsed, "tx/s")
}

// BenchmarkBatchLinger measures the throughput of the writer for different
// lingers.
func BenchmarkBatchLinger(b *testing.B) {
	for _, linger := range []time.Duration{100 * time.Microsecond, time.Millisecond, 5 * time.Millisecond} {
		b.Run(linger.String(), func(b *testing.B) {
			benchBatch(b, batch.WithMaxLinger(linger))
		})
	}
}
