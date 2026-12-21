package store

import (
	"context"
	"path/filepath"
	"testing"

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
