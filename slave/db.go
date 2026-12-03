package slave

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"
)

// db is the connection to the replica database.
//
// The connection runs the checkpoints of the log. The busy timeout is zero:
// the applier does not wait for the locks of SQLite, it reports that the
// replica is busy.
type db struct {
	conn *sql.DB
}

// openDB opens the connection to the replica at path.
//
// The connection creates the shared memory file of the replica and it builds
// the index of the log.
func openDB(path string) (*db, error) {
	conn, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=0")
	if err != nil {
		return nil, fmt.Errorf("slave: open the replica: %w", err)
	}
	// The pool holds one connection: the pragmas and the checkpoints have
	// to run on the same connection.
	conn.SetMaxOpenConns(1)
	d := &db{conn: conn}
	if err := d.touch(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return d, nil
}

// touch reads the journal mode of the replica.
//
// The replica has to be in the write-ahead log mode: SQLite only reads the
// log next to the database when the header of the database says so.
func (d *db) touch() error {
	var mode string
	if err := d.conn.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("slave: read the journal mode of the replica: %w", err)
	}
	if mode != "wal" {
		return fmt.Errorf("%w: the journal mode is %q", ErrNotWALMode, mode)
	}
	return nil
}

// checkpoint empties the log of the replica into the database.
//
// It reports whether a reader of the replica held the log from being
// emptied, the number of the frames of the log and the number of the frames
// that were written into the database.
func (d *db) checkpoint() (bool, int, int, error) {
	var busy, log, ckpt int
	if err := d.conn.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &ckpt); err != nil {
		return false, 0, 0, err
	}
	return busy != 0, log, ckpt, nil
}

// close closes the connection to the replica.
func (d *db) close() error {
	return d.conn.Close()
}
