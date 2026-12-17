package slave

import (
	"fmt"
	"os"
)

// The layout of the header of the index of the log.
//
// The index of the log lives in the shared memory file of the database. It
// maps the pages of the database to the frames of the log. SQLite builds it
// when a connection opens the database and it keeps it up to date when
// SQLite writes the log itself.
//
// The applier writes the log itself, the index does not know about the
// frames it writes. SQLite builds the index from the log again when the
// header of the index says that it is not usable.
const (
	// walIndexHeaderSize is the size of the header of the index.
	walIndexHeaderSize = 48
	// walIndexInitOffset is the offset of the flag that says whether the
	// index is usable. The header is written twice, the second copy is
	// right behind the first one.
	walIndexInitOffset = 12
)

// invalidateIndex makes SQLite build the index of the log again.
//
// The index maps the pages of the database to the frames of the log. The
// applier writes the frames of the stream into the log itself, the index
// does not know about them. Clearing the flag of the header makes SQLite
// build the index from the log the next time a connection reads the
// replica.
//
// The header of the index is written by SQLite and by nobody else. Clearing
// the flag cannot corrupt the database: SQLite builds the index from the log
// when it finds the flag clear.
func (a *applier) invalidateIndex() error {
	f, err := os.OpenFile(a.shmPath, os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsNotExist(err) {
			// No connection has opened the replica yet, the index is built
			// when the first one does.
			return nil
		}
		return fmt.Errorf("slave: open the shared memory of the replica: %w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("slave: stat the shared memory of the replica: %w", err)
	}
	if info.Size() < 2*walIndexHeaderSize {
		// The index was not built yet.
		return nil
	}
	for _, off := range []int64{walIndexInitOffset, walIndexInitOffset + walIndexHeaderSize} {
		if _, err := f.WriteAt([]byte{0}, off); err != nil {
			return fmt.Errorf("slave: clear the index of the log: %w", err)
		}
	}
	return nil
}
