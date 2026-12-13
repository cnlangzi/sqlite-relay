package driver

import (
	"database/sql"
	"database/sql/driver"

	"github.com/cnlangzi/sqlite-relay/internal/conn"
)

// Quiescer stops and resumes the business connections.
//
// The business connections wait for the quiescer before they run a statement
// outside of a transaction. A statement of a transaction that is already open
// is let through, so that the transaction can finish.
//
// The quiescer counts the transactions and the rows that are in flight: a
// quiesce waits for them to drain.
//
// The reclaim of the driver holds the business for the time of its checkpoint.
// The hold belongs to the driver: a business that is quiesced keeps its gate
// closed when the hold is given back.
type Quiescer = conn.Quiescer

// SlowEvent is a statement of the business that ended.
//
// The observer of a business connection gets it.
type SlowEvent = conn.SlowEvent

// SlowObserver watches the statements of the business connections.
//
// The observer is called when a statement of a business connection ends: the
// statements of the control connections of the driver are not watched, they
// are not the statements of the business.
type SlowObserver = conn.SlowObserver

// Connector returns the connector of the business connections of the primary
// database.
//
// Every connection it opens carries the invariants of the primary database
// and the WAL hook of the driver, so that the commits of the business reach
// the consumer of the driver. The connections wait for the gate of the
// business before they run a statement outside of a transaction.
//
// The connector opens no connection of its own: the caller opens the pool it
// belongs to.
func (d *Driver) Connector() driver.Connector {
	return d.business
}

// Managed returns the number of physical connections the driver owns.
func (d *Driver) Managed() int {
	return d.conns.Len()
}

// checkInvariants verifies the connection level invariants of every managed
// connection.
//
// The read only connections of the business belong to the reader alone: they
// hold no hook that could get lost, so they are not patrolled.
func (d *Driver) checkInvariants() error {
	for _, c := range d.conns.Snapshot() {
		if err := c.CheckInvariants(); err != nil {
			return err
		}
	}
	return nil
}

// openPool opens a pool of the control connections of the driver.
func (d *Driver) openPool(maxOpen int) (*sql.DB, error) {
	connector, err := conn.New(d.cfg.DSN,
		conn.WithHook(d.walHook),
		conn.WithBusyTimeout(d.cfg.BusyTimeout),
		conn.WithRegistry(d.conns),
	)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	if maxOpen > 0 {
		db.SetMaxOpenConns(maxOpen)
		db.SetMaxIdleConns(maxOpen)
	}
	return db, nil
}
