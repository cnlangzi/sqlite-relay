// Command relay shows how an application uses SQLiteRelay.
//
// The program opens a primary database, attaches the source runtime to it,
// connects a replica to the runtime, writes rows and reads them from the
// replica while the relay writes to it.
//
// The replica is a SQLite database in the write-ahead log mode: the business
// reads it with a read-only connection and it never sees half a transaction.
//
// Run it with:
//
//	go run ./examples/relay
//
// The work directory is a temporary directory unless the flag -dir names one.
// A work directory that the caller names is kept, a temporary one is removed
// when the program ends. A work directory that the caller names has to be
// empty: the program writes the database of the relay into it and it cannot
// run twice in the same directory.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/cnlangzi/sqlite-relay/batch"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/slave"
	"github.com/cnlangzi/sqlite-relay/source"
	"github.com/cnlangzi/sqlite-relay/spool"
	"github.com/cnlangzi/sqlite-relay/store"

	_ "github.com/mattn/go-sqlite3"
)

// The identity of the relay of the example.
const (
	// databaseID is the name of the database of the relay.
	databaseID = "app.db"
	// streamID is the number of the stream of the relay.
	streamID = 1
	// peerID is the name of the peer of the relay.
	peerID = "replica-1"
	// token is the shared token of the two sides of the relay.
	token = "the shared token of the example"
)

// schema is the schema of the primary database.
const schema = "CREATE TABLE accounts(id INTEGER PRIMARY KEY, name TEXT NOT NULL, balance INTEGER NOT NULL)"

// catchUpTimeout is the time the example waits for the replica.
const catchUpTimeout = 30 * time.Second

// The transactions of the stream and the rows of the business.
//
// The writer of the store batches the writes of the business: the schema of
// the primary database is one transaction of the stream, the rows the business
// writes before the reader opens the replica are one transaction and the rows
// it writes while the reader holds the replica open are one transaction. The
// sequence numbers of the stream count them.
const (
	// schemaSeq is the sequence number of the transaction of the schema.
	schemaSeq = 1
	// firstBatchSeq is the sequence number of the transaction of the rows
	// the business writes before the reader opens the replica.
	firstBatchSeq = schemaSeq + 1
	// firstRows is the number of the rows the business writes before the
	// reader opens the replica.
	firstRows = 100
	// secondRows is the number of the rows the business writes while the
	// reader holds the replica open.
	secondRows = 50
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "relay: %v\n", err)
		os.Exit(1)
	}
}

// run runs the whole life of a relay.
func run() error {
	dir := flag.String("dir", "", "the work directory of the relay, a temporary directory by default, an empty one")
	addr := flag.String("addr", "127.0.0.1:0", "the address the primary listens on")
	flag.Parse()

	root, cleanup, err := workDir(*dir)
	if err != nil {
		return err
	}
	defer cleanup()
	fmt.Printf("the work directory is %s\n", root)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tokenFile := filepath.Join(root, "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		return fmt.Errorf("write the token: %w", err)
	}

	// The business opens the store. The store owns every connection to the
	// primary database inside the process: the writer batches the writes
	// and the read pool serves the reads.
	st, err := store.Open(ctx,
		store.WithDSN(filepath.Join(root, databaseID)+"?_journal_mode=WAL"),
		store.WithReadDSN(filepath.Join(root, databaseID)),
		// The writer of the example commits its batches right away: the
		// relay captures the increments of every batch of the business.
		store.WithBatch(batch.WithMaxLinger(10*time.Millisecond)),
	)
	if err != nil {
		return fmt.Errorf("open the store: %w", err)
	}
	defer func() { _ = st.Close() }()
	if err := write(ctx, st, func(tx *batch.Tx) error {
		_, err := tx.Exec(schema)
		return err
	}); err != nil {
		return fmt.Errorf("create the schema: %w", err)
	}

	// The relay: the source runtime captures the increments of the primary
	// database, it keeps them in its spool and it pushes them to the
	// replica.
	peer, err := source.Open(ctx, source.Config{
		Driver: st.Driver(),
		Spool: spool.Config{
			Root: filepath.Join(root, "spool"),
			Mode: spool.ModeFull,
		},
		Protocol: protocol.Config{
			TokenFile:  tokenFile,
			DatabaseID: databaseID,
			StreamID:   streamID,
		},
		SnapshotDir: filepath.Join(root, "snapshots"),
	})
	if err != nil {
		return fmt.Errorf("open the source: %w", err)
	}
	defer func() { _ = peer.Close() }()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", *addr, err)
	}
	defer func() { _ = ln.Close() }()

	// The errors of the two sides of the relay: a side that ends tells why
	// it ended.
	runErr := make(chan error, 2)
	go func() { runErr <- peer.Run(ctx, ln) }()

	// The replica side of the relay. It has no baseline when it connects:
	// it asks the source for a snapshot of the primary database.
	speer, err := slave.Open(ctx, slave.Config{
		Root: filepath.Join(root, "replicas"),
		Protocol: protocol.Config{
			TokenFile:  tokenFile,
			DatabaseID: databaseID,
			StreamID:   streamID,
			PeerID:     peerID,
		},
	})
	if err != nil {
		return fmt.Errorf("open the replica: %w", err)
	}
	go func() { runErr <- speer.Run(ctx, ln.Addr().String()) }()

	// The business writes. The relay does not hold the batch up: it captures
	// the increment in the background.
	if err := insert(ctx, st, firstRows, 0); err != nil {
		return err
	}
	if err := waitForCatchUp(peer, speer, firstBatchSeq, runErr); err != nil {
		return err
	}
	fmt.Println("the replica caught up with the primary")

	// The business reads the replica. The connection is read-only: the relay
	// is the only writer of the replica and it writes the log next to it
	// while the reader holds the database open.
	reader, err := openReplica(root)
	if err != nil {
		return err
	}
	defer func() { _ = reader.Close() }()
	rows, err := countRows(reader)
	if err != nil {
		return err
	}
	fmt.Printf("the replica holds %d rows\n", rows)
	if rows != firstRows {
		return fmt.Errorf("the replica holds %d rows, want %d", rows, firstRows)
	}

	// The business writes a batch of its own while the reader holds the
	// replica open. The rows of the batch reach the replica together: the
	// reader never sees half of them.
	if err := insert(ctx, st, secondRows, firstRows); err != nil {
		return err
	}
	seen, err := readUntil(reader, firstRows+secondRows)
	if err != nil {
		return err
	}
	for _, n := range seen {
		if n != firstRows && n != firstRows+secondRows {
			return fmt.Errorf("the reader saw the replica hold %d rows, want %d or %d", n, firstRows, firstRows+secondRows)
		}
	}
	fmt.Printf("the reader saw the replica hold %v rows\n", seen)
	return nil
}

// workDir returns the work directory of the relay.
//
// A temporary directory is created when the caller does not name one. The
// cleanup of a temporary directory removes it, the cleanup of a directory of
// the caller keeps it.
func workDir(dir string) (string, func(), error) {
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", nil, fmt.Errorf("create the work directory %s: %w", dir, err)
		}
		return dir, func() {}, nil
	}
	tmp, err := os.MkdirTemp("", "sqlite-relay-example-")
	if err != nil {
		return "", nil, fmt.Errorf("create the work directory: %w", err)
	}
	return tmp, func() { _ = os.RemoveAll(tmp) }, nil
}

// write hands an action to the writer of the store and waits for its commit.
//
// The action runs in the transaction of its batch. The commit of the batch is
// the transaction the relay captures.
func write(ctx context.Context, st *store.Store, action func(*batch.Tx) error) error {
	ticket, err := st.Write(ctx, action)
	if err != nil {
		return err
	}
	return ticket.Await(ctx)
}

// insert writes n rows into the accounts table in one transaction.
//
// The names of the rows start at first: two batches of the business do not
// share a name. The rows of the batch reach the replica together: a reader
// of the replica sees all of them or none of them.
func insert(ctx context.Context, st *store.Store, n, first int) error {
	return write(ctx, st, func(tx *batch.Tx) error {
		for i := range n {
			id := first + i
			if _, err := tx.Exec("INSERT INTO accounts(name, balance) VALUES(?, ?)",
				fmt.Sprintf("account-%d", id), id*100); err != nil {
				return fmt.Errorf("write the row %d: %w", id, err)
			}
		}
		return nil
	})
}

// countRows returns the number of the rows of the accounts table.
func countRows(db *sql.DB) (int, error) {
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM accounts").Scan(&n); err != nil {
		return 0, fmt.Errorf("count the rows of the accounts table: %w", err)
	}
	return n, nil
}

// readUntil counts the rows of the replica until it holds the wanted number
// of them.
//
// It returns the numbers of the rows it saw. The rows of a transaction reach
// the replica together: the count stands at the number of the rows before the
// transaction or at the number of the rows after it, never in between.
func readUntil(db *sql.DB, want int) ([]int, error) {
	var seen []int
	deadline := time.Now().Add(catchUpTimeout)
	for {
		n, err := countRows(db)
		if err != nil {
			return nil, err
		}
		if len(seen) == 0 || seen[len(seen)-1] != n {
			seen = append(seen, n)
		}
		if n == want {
			return seen, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("the replica holds %d rows, want %d", n, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// openReplica opens the replica for the business.
//
// The business reads the replica while the relay writes to it: the
// connection is read-only and it holds the log of the replica open.
func openReplica(root string) (*sql.DB, error) {
	path := filepath.Join(root, "replicas", databaseID, "replica.db")
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("open the replica: %w", err)
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// waitForCatchUp waits until the replica holds every increment of the
// primary.
//
// The condition has to hold for a moment: the capture of the source runs
// after the commit of the business and a sample may be taken before the last
// transaction reached the spool.
//
// A side of the relay that ends ends the wait: the error it reports is the
// reason the replica does not catch up.
func waitForCatchUp(peer *source.Peer, speer *slave.Peer, seq uint64, runErr <-chan error) error {
	deadline := time.Now().Add(catchUpTimeout)
	var since time.Time
	for {
		select {
		case err := <-runErr:
			if err == nil {
				return errors.New("a side of the relay ended")
			}
			return fmt.Errorf("a side of the relay ended: %w", err)
		default:
		}
		captured := peer.Stats().CapturedSeq
		applied := speer.Stats().AppliedSeq
		if captured >= seq && applied >= captured {
			if since.IsZero() {
				since = time.Now()
			} else if time.Since(since) > 100*time.Millisecond {
				return nil
			}
		} else {
			since = time.Time{}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the replica applied %d of the %d transactions of the primary in %s",
				applied, captured, catchUpTimeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
