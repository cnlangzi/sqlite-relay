package source

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// startBackup opens a backup and lets it connect to the source.
//
// The cleanup waits for the peer to stop: the peer writes into its
// directory, the removal of the directory must not race with it.
func startBackup(t *testing.T, root string, cfg Config, addr string) *backup.Peer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	p, err := backup.Open(ctx, backup.Config{
		Root: root,
		Protocol: protocol.Config{
			TokenFile:  cfg.Protocol.TokenFile,
			DatabaseID: cfg.Protocol.DatabaseID,
			StreamID:   cfg.Protocol.StreamID,
			PeerID:     "peer-1",
			BackoffMin: cfg.Protocol.BackoffMin,
			BackoffMax: cfg.Protocol.BackoffMax,
		},
	})
	if err != nil {
		cancel()
		t.Fatalf("open the backup: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx, addr)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return p
}

// backupPath returns the path of the database of the backup.
func backupPath(root string) string {
	return filepath.Join(root, testDatabaseID, "backup.db")
}

// query reads the rows of a table of a database.
func query(t *testing.T, path string) []string {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		t.Fatalf("open the database: %v", err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatalf("query the database: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// TestTheRelayMovesTheIncrementsToTheBackup checks that the increments of
// the primary database end up in the database of the backup.
func TestTheRelayMovesTheIncrementsToTheBackup(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)

	// The backup has no baseline, the source sends it a snapshot.
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}
	if rows := query(t, backupPath(backups)); len(rows) != 1 || rows[0] != "a" {
		t.Fatalf("the backup holds %v, want the rows of the primary database", rows)
	}

	// The increments that follow the baseline are applied.
	insert(t, d, "b")
	if !waitFor(t, func() bool { return len(query(t, backupPath(backups))) == 2 }) {
		t.Fatalf("the backup holds %v, want the rows of the primary database", query(t, backupPath(backups)))
	}

	// The backup acknowledges the increments and the source collects the
	// segments.
	if !waitFor(t, func() bool { return src.Stats().PeerSeq == src.Stats().CapturedSeq }) {
		t.Errorf("the peers acknowledged %d transactions, the source captured %d", src.Stats().PeerSeq, src.Stats().CapturedSeq)
	}
	st := src.Stats()
	if st.LagSeq != 0 {
		t.Errorf("the source lags %d transactions, want 0", st.LagSeq)
	}
	if st.Spool.UnackedSegments != 0 {
		t.Errorf("the spool holds %d unacknowledged segments, want 0", st.Spool.UnackedSegments)
	}
	// The segments that the backup acknowledged are collected.
	if st.Spool.Segments != 0 {
		t.Errorf("the spool holds %d segments after the backup acknowledged the stream", st.Spool.Segments)
	}
}

// TestTheRelayCapturesNothingWithoutABackup checks that the primary side
// captures nothing when no backup ever connected.
//
// The primary database is on its own: the relay does not read the log and it
// does not write the segments of the spool.
func TestTheRelayCapturesNothingWithoutABackup(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p := startRuntime(t, cfg)
	for i := range 10 {
		insert(t, d, string(rune('a'+i)))
	}

	time.Sleep(200 * time.Millisecond)
	st := p.Stats()
	if st.CapturedSeq != 0 {
		t.Errorf("the runtime captured %d transactions, want none", st.CapturedSeq)
	}
	if st.Spool.Segments != 0 {
		t.Errorf("the spool holds %d segments, want none", st.Spool.Segments)
	}
	// The driver writes the frames of the log back: the log of the primary
	// database does not grow.
	if !waitFor(t, func() bool { return p.Stats().Driver.Checkpoint.Checkpointed > 0 }) {
		t.Errorf("the driver did not write the frames back: %+v", p.Stats().Driver.Checkpoint)
	}
}

// TestTheRelayGivesTheBaselineToTheBackupThatComesLate checks that the
// backup that connects after the collection of the spool gets the state of
// the primary database.
//
// The segments of the spool are gone: the backup has no stream to catch up
// with. The snapshot of the source is the baseline of the backup.
func TestTheRelayGivesTheBaselineToTheBackupThatComesLate(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	// The runtime waits for a peer: the stream of the segments is empty.
	if !waitFor(t, func() bool { return !src.Stats().Capturing }) {
		t.Fatal("the runtime does not wait for a peer")
	}

	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	// The backup has no baseline: the source sends it a snapshot.
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}
	if rows := query(t, backupPath(backups)); len(rows) != 1 || rows[0] != "a" {
		t.Fatalf("the backup holds %v, want the rows of the primary database", rows)
	}
}

// TestTheRelayResyncsTheBackupAfterAStreamReset checks that the backup gets
// a new baseline when the stream of the source is reset.
//
// The segments of the old stream are gone and the sequence numbers of the
// new stream start over. The session of the backup has to end, otherwise it
// waits for segments that will never come.
func TestTheRelayResyncsTheBackupAfterAStreamReset(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}

	// The stream of the source is reset.
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}

	// The backup asks for a new baseline and installs it.
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 1 }) {
		t.Fatalf("the backup installed %d snapshots, want 2", bp.Stats().Snapshots)
	}

	// The increments that follow the new baseline are applied.
	insert(t, d, "b")
	if !waitFor(t, func() bool { return len(query(t, backupPath(backups))) == 2 }) {
		t.Fatalf("the backup holds %v, want the rows of the primary database", query(t, backupPath(backups)))
	}
	if !waitFor(t, func() bool { return !src.Stats().SnapshotRequired }) {
		t.Errorf("the runtime still asks for a new baseline: %s", src.Stats().SnapshotReason)
	}
}

// TestTheRelayDoesNotRepeatTheTransactionsOfTheBaseline checks that the
// backup does not apply the transactions that its baseline covers.
//
// The stream of the source breaks: the backup takes a new baseline and the
// transactions that follow it enter the stream. The rows of the backup are the
// rows of the primary database: no transaction is applied twice and none is
// missing.
func TestTheRelayDoesNotRepeatTheTransactionsOfTheBaseline(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, path := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}

	// The stream of the source breaks: the backup takes a new baseline.
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 1 }) {
		t.Fatalf("the backup installed %d snapshots, want 2", bp.Stats().Snapshots)
	}

	// The transactions that follow the baseline enter the stream.
	insert(t, d, "b")
	insert(t, d, "c")
	if !waitFor(t, func() bool { return len(query(t, backupPath(backups))) == 3 }) {
		t.Fatalf("the backup holds %v, want the rows of the primary database", query(t, backupPath(backups)))
	}
	want := rowCount(t, path)
	if got := rowCount(t, backupPath(backups)); got != want {
		t.Errorf("the backup holds %d rows, want %d", got, want)
	}
}

// TestTheRelayHealsTheBackupThatWasPausedWhenTheStreamBroke checks that a
// backup that was paused when the stream of the source was reset gets a new
// baseline.
//
// The backup cannot ask for a snapshot while it is paused: the business
// holds the database. The resume ends the pause and the backup asks for the
// new baseline.
func TestTheRelayHealsTheBackupThatWasPausedWhenTheStreamBroke(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := bp.Pause(ctx); err != nil {
		t.Fatalf("Pause: %v", err)
	}

	// The stream of the source is reset while the backup is paused.
	if err := src.breakStream(context.Background(), driver.ErrSnapshotRequired); err != nil {
		t.Fatalf("breakStream: %v", err)
	}

	// The backup notices that the stream of the source is not its stream.
	if !waitFor(t, func() bool { return bp.Stats().SnapshotRequired > 0 }) {
		t.Fatal("the backup did not notice that the stream of the source was reset")
	}

	// The resume ends the pause and reports that the backup needs a new
	// baseline.
	if err := bp.Resume(ctx); !errors.Is(err, backup.ErrSnapshotRequired) {
		t.Fatalf("the resume returned %v, want ErrSnapshotRequired", err)
	}
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 1 }) {
		t.Fatalf("the backup installed %d snapshots, want 2", bp.Stats().Snapshots)
	}
}

// TestTheRelayKeepsThePrimaryAliveWhileTheBackupIsPaused checks that the
// primary side keeps capturing and keeps checkpointing while the backup
// serves its database to the business.
func TestTheRelayKeepsThePrimaryAliveWhileTheBackupIsPaused(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)
	insert(t, d, "a")

	src, addr := startPeerAt(t, cfg)
	backups := filepath.Join(dir, "backups")
	bp := startBackup(t, backups, cfg, addr)
	if !waitFor(t, func() bool { return bp.Stats().Snapshots > 0 }) {
		t.Fatal("the backup did not take the snapshot of the source")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := bp.Pause(ctx); err != nil {
		t.Fatalf("Pause: %v", err)
	}

	// The primary side keeps capturing while the backup is paused.
	insert(t, d, "b")
	if !waitFor(t, func() bool { return src.Stats().CapturedSeq >= 1 }) {
		t.Fatalf("the runtime captured %d transactions, want 1", src.Stats().CapturedSeq)
	}

	// The backup catches up when it is resumed.
	if err := bp.Resume(ctx); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if !waitFor(t, func() bool { return len(query(t, backupPath(backups))) == 2 }) {
		t.Fatalf("the backup holds %v, want the rows of the primary database", query(t, backupPath(backups)))
	}
}
