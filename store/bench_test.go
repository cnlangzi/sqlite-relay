package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
)

// BenchmarkStoreRead measures the queries of the read pool that run next to
// each other.
func BenchmarkStoreRead(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.db")
	st, err := Open(context.Background(),
		WithDSN(path+"?_journal_mode=WAL"),
		WithReadDSN(path),
		WithScanInterval(0),
	)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { st.Close() })

	ticket, err := st.Write(context.Background(), func(tx *batch.Tx) error {
		_, err := tx.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
		return err
	})
	if err != nil {
		b.Fatalf("write: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		b.Fatalf("the action failed: %v", err)
	}
	ticket, err = st.Write(context.Background(), func(tx *batch.Tx) error {
		_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
		return err
	})
	if err != nil {
		b.Fatalf("write: %v", err)
	}
	if err := ticket.Await(context.Background()); err != nil {
		b.Fatalf("the action failed: %v", err)
	}

	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var n int
			if err := st.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil {
				b.Errorf("query: %v", err)
				return
			}
		}
	})
}

// BenchmarkStoreWrite measures the throughput of the writer of the store.
//
// The write path of the driver writes the frames of the log back after a
// commit. A reader that holds the log keeps the frames of the log in the
// log: the write path has nothing to write back then and it must not wait
// for the acknowledgement of the consumer on every commit.
func BenchmarkStoreWrite(b *testing.B) {
	b.Run("no-long-read", func(b *testing.B) { benchStoreWrite(b, false) })
	b.Run("long-read", func(b *testing.B) { benchStoreWrite(b, true) })
}

// benchStoreWrite measures the throughput of the writer of the store.
//
// The consumer of the driver acknowledges the increments: the write path
// waits for the acknowledgement when it writes the frames of the log back.
func benchStoreWrite(b *testing.B, longRead bool) {
	path := filepath.Join(b.TempDir(), "bench.db")
	st, err := Open(context.Background(),
		WithDSN(path+"?_journal_mode=WAL"),
		WithReadDSN(path),
		WithScanInterval(time.Hour),
		WithBatch(batch.WithMaxLinger(0)),
	)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { st.Close() })

	ctx := context.Background()
	ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
		_, err := tx.Exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
		return err
	})
	if err != nil {
		b.Fatalf("write: %v", err)
	}
	if err := ticket.Await(ctx); err != nil {
		b.Fatalf("the action failed: %v", err)
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ackStore(st, stop)
	}()
	defer func() {
		close(stop)
		<-done
	}()

	if longRead {
		// The reader holds the log: the frames of the log wait for it.
		rows, err := st.Query(ctx, "SELECT count(*) FROM t")
		if err != nil {
			b.Fatalf("query: %v", err)
		}
		defer rows.Close()
		if !rows.Next() {
			b.Fatal("the query returned no row")
		}
	}

	b.ResetTimer()
	for range b.N {
		ticket, err := st.Write(ctx, func(tx *batch.Tx) error {
			_, err := tx.Exec("INSERT INTO t(v) VALUES('x')")
			return err
		})
		if err != nil {
			b.Fatalf("write: %v", err)
		}
		if err := ticket.Await(ctx); err != nil {
			b.Fatalf("the action failed: %v", err)
		}
	}
	b.StopTimer()
	// The consumer has to keep up: a consumer that stopped changes the
	// measurement.
	select {
	case <-done:
		b.Fatal("the consumer of the driver stopped: the measurement is not valid")
	default:
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "writes/s")
}
