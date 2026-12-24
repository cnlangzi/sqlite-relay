package source

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/driver"
	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/snapshot"
	"github.com/cnlangzi/sqlite-relay/spool"
)

// TestOpenNamesTheMissingField checks that the runtime refuses a
// configuration that is not complete.
func TestOpenNamesTheMissingField(t *testing.T) {
	dir := t.TempDir()
	d, _ := newTestDriver(t, dir)

	for _, tc := range []struct {
		name string
		cfg  Config
		want string
	}{
		{
			name: "the driver",
			cfg:  testConfig(t, dir),
			want: "driver",
		},
		{
			name: "the root of the spool",
			cfg: func() Config {
				cfg := testConfig(t, dir)
				cfg.Spool.Root = ""
				return cfg
			}(),
			want: "root",
		},
		{
			name: "the database ID",
			cfg: func() Config {
				cfg := testConfig(t, dir)
				cfg.Protocol.DatabaseID = ""
				return cfg
			}(),
			want: "database ID",
		},
		{
			name: "the directory of the snapshots",
			cfg: func() Config {
				cfg := testConfig(t, dir)
				cfg.SnapshotDir = ""
				return cfg
			}(),
			want: "snapshots",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			if tc.name == "the driver" {
				cfg.Driver = nil
			} else {
				cfg.Driver = d
			}
			_, err := Open(context.Background(), cfg)
			if err == nil {
				t.Fatal("the runtime opened a configuration that is not complete")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("the error %q does not name %q", err, tc.want)
			}
		})
	}
}

// TestOpenNamesTheLimitsThatContradict checks that the runtime refuses a
// configuration whose limits contradict each other.
//
// The spool and the write-ahead log of the primary database live on different
// disks and they hold different increments: the limit of the spool has to be
// the bigger one. The error names both limits.
func TestOpenNamesTheLimitsThatContradict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		spool   int64
		wal     int64
		wantErr bool
	}{
		{name: "the limit of the spool is the limit of the log", spool: 64 << 10, wal: 64 << 10, wantErr: true},
		{name: "the limit of the spool is below the limit of the log", spool: 32 << 10, wal: 64 << 10, wantErr: true},
		{name: "the limit of the spool is above the limit of the log", spool: 64 << 10, wal: 32 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testConfig(t, dir)
			cfg.Driver, _ = newTestDriverWith(t, dir, driver.WithWALMaxBytes(tc.wal))
			cfg.Spool.MaxBytes = tc.spool

			p, err := Open(context.Background(), cfg)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer p.Close()
				return
			}
			if err == nil {
				t.Fatal("the runtime opened a configuration whose limits contradict each other")
			}
			// The error names both limits.
			for _, want := range []string{strconv.FormatInt(tc.spool, 10), strconv.FormatInt(tc.wal, 10)} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error %q does not name %q", err, want)
				}
			}
		})
	}
}

// TestOpenTakesTheDefaultLimits checks that the runtime opens the default
// configuration.
//
// The default limit of the spool is a gigabyte and the default limit of the
// log of the primary database is half of it.
func TestOpenTakesTheDefaultLimits(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Driver, _ = newTestDriver(t, dir)

	p, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	st := p.Stats()
	if st.Spool.MaxBytes != 1<<30 {
		t.Errorf("the limit of the spool is %d bytes, want %d", st.Spool.MaxBytes, 1<<30)
	}
	if st.Driver.WALMaxBytes != 512<<20 {
		t.Errorf("the limit of the log is %d bytes, want %d", st.Driver.WALMaxBytes, 512<<20)
	}
}

// TestTheLimitsOfTheRuntimeAreTheLimitsOfTheCaller checks that the runtime
// uses the limits of the caller and does not convert them into each other.
//
// The limit of the spool and the limit of the log are two budgets: they hold
// different increments and they live on different disks.
func TestTheLimitsOfTheRuntimeAreTheLimitsOfTheCaller(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Driver, _ = newTestDriverWith(t, dir, driver.WithWALMaxBytes(64<<10))
	cfg.Spool.MaxBytes = 128 << 10

	p, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	st := p.Stats()
	if st.Spool.MaxBytes != 128<<10 {
		t.Errorf("the limit of the spool is %d bytes, want %d", st.Spool.MaxBytes, 128<<10)
	}
	if st.Driver.WALMaxBytes != 64<<10 {
		t.Errorf("the limit of the log is %d bytes, want %d", st.Driver.WALMaxBytes, 64<<10)
	}
}

// TestPeerIsTheCaptureOfTheSnapshots checks that the runtime stands the
// capture still while a snapshot is taken.
func TestPeerIsTheCaptureOfTheSnapshots(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Driver, _ = newTestDriver(t, dir)

	p, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()

	// The runtime is the capture of the snapshots: the producer of the
	// snapshots suspends the capture while it takes a snapshot.
	var _ snapshot.Capture = p
}

// TestCaptureWritesTheTransactionsIntoTheSpool checks that the runtime
// writes every committed transaction into the spool.
func TestCaptureWritesTheTransactionsIntoTheSpool(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	for _, v := range []string{"a", "b", "c"} {
		insert(t, d, v)
	}

	// The table and the three rows are four transactions.
	if !waitFor(t, func() bool { return len(segmentTxs(t, cfg.Spool.Root)) >= 4 }) {
		t.Fatalf("the spool holds %d transactions, want 4", len(segmentTxs(t, cfg.Spool.Root)))
	}
	for i, tx := range segmentTxs(t, cfg.Spool.Root) {
		if tx.Seq != uint64(i+1) {
			t.Fatalf("the transaction %d has the sequence number %d, want %d", i, tx.Seq, i+1)
		}
	}
	if st := p.Stats(); st.CapturedSeq < 4 {
		t.Errorf("the runtime captured %d transactions, want 4", st.CapturedSeq)
	}
}

// TestCaptureSurvivesLostNotifications checks that the transactions are
// captured even when the notifications of the driver are dropped.
//
// The notifications are a wake-up hint, the periodic scan finds the
// transactions that the hint did not report.
func TestCaptureSurvivesLostNotifications(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	// The notifications are dropped before the runtime sees them.
	go func() {
		for range d.Events() {
		}
	}()

	p := startPeer(t, cfg)
	createTable(t, d)
	for _, v := range []string{"a", "b", "c", "d", "e"} {
		insert(t, d, v)
	}

	if !waitFor(t, func() bool { return len(segmentTxs(t, cfg.Spool.Root)) >= 6 }) {
		t.Fatalf("the spool holds %d transactions, want 6", len(segmentTxs(t, cfg.Spool.Root)))
	}
	if st := p.Stats(); st.CapturedSeq < 6 {
		t.Errorf("the runtime captured %d transactions, want 6", st.CapturedSeq)
	}
}

// TestCaptureWaitsForTheBarrierOfTheSpool checks that the capture
// acknowledgement does not move before the increments crossed the
// persistence barrier of the spool.
func TestCaptureWaitsForTheBarrierOfTheSpool(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Spool.Mode = spool.ModeNormal
	// The barrier runs once an hour, the transactions never reach it.
	cfg.Spool.SyncInterval = time.Hour
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")
	time.Sleep(300 * time.Millisecond)

	st := p.Stats()
	if st.CapturedSeq != 0 {
		t.Errorf("the runtime captured %d transactions, want 0", st.CapturedSeq)
	}
	if st.Driver.AckPosition.Frame != 0 {
		t.Errorf("the driver acknowledged the frame %d, want 0", st.Driver.AckPosition.Frame)
	}
	if n := len(segmentTxs(t, cfg.Spool.Root)); n != 0 {
		t.Errorf("the spool published %d transactions, want 0", n)
	}
}

// TestCaptureHandsTheDurableAckToTheDriver checks that the capture
// acknowledgement and the durable acknowledgement of the spool move
// together.
func TestCaptureHandsTheDurableAckToTheDriver(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Spool.Mode = spool.ModeNormal
	cfg.Spool.SyncInterval = 10 * time.Millisecond
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")

	// The durable acknowledgement reaches the driver. The log may be
	// restarted in the meantime, the driver forgets the acknowledgement of
	// the old generation then.
	acked := false
	if !waitFor(t, func() bool {
		st := p.Stats()
		if st.Driver.AckPosition.Frame > 0 {
			acked = true
		}
		return acked && st.CapturedSeq > 0
	}) {
		t.Errorf("the runtime captured %d transactions and the driver acknowledged the frame %d, want the durable acknowledgement to reach the driver",
			p.Stats().CapturedSeq, p.Stats().Driver.AckPosition.Frame)
	}
}

// TestCaptureContinuesAfterASegmentIsFull checks that the transaction that
// did not fit into the segment is written into the next one.
func TestCaptureContinuesAfterASegmentIsFull(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	// A segment holds a single transaction.
	cfg.Spool.SegmentMaxBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	for _, v := range []string{"a", "b", "c"} {
		insert(t, d, v)
	}

	if !waitFor(t, func() bool { return len(segmentTxs(t, cfg.Spool.Root)) >= 4 }) {
		t.Fatalf("the spool holds %d transactions, want 4", len(segmentTxs(t, cfg.Spool.Root)))
	}
	for i, tx := range segmentTxs(t, cfg.Spool.Root) {
		if tx.Seq != uint64(i+1) {
			t.Fatalf("the transaction %d has the sequence number %d, want %d", i, tx.Seq, i+1)
		}
	}
	if st := p.Stats(); st.CapturedSeq < 4 {
		t.Errorf("the runtime captured %d transactions, want 4", st.CapturedSeq)
	}
}

// TestCaptureStandsStillWhenTheSpoolIsFull checks that the runtime keeps the
// increments it could not write and that it does not acknowledge the frames
// of the log.
//
// The collection of the segments does not run: the segments of the spool stay
// on the disk and the spool does not get the room again on its own. A runtime
// that never had a peer collects the segments and keeps capturing.
func TestCaptureStandsStillWhenTheSpoolIsFull(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	// The spool holds a few transactions only. The limit of the log of the
	// primary database is below it: the runtime does not protect the primary
	// database while the spool is full and the capture stands still.
	cfg.Spool.MaxBytes = 1 << 20
	d, _ := spoolDriverWithWork(t, dir, 512<<10)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	// The business writes until the spool is full: the log of the primary
	// database may not grow past the limit of the driver, or the stream is
	// given up with the frames that the capture did not acknowledge.
	//
	// The business writes slowly: the driver writes the frames that the
	// capture acknowledged back into the database file and the frames of the
	// generation that is alive stay below the limit of the driver.
	for i := range 300 {
		insert(t, d, string(rune('a'+i)))
		if p.Stats().SpoolFull {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if !waitFor(t, func() bool { return p.Stats().SpoolFull }) {
		t.Fatal("the runtime did not report that the spool is full")
	}
	st := p.Stats()
	if st.LastError == "" {
		t.Error("the runtime did not report the failure of the last round")
	}
	// The spool is full: the transaction waits for the room to come back.
	// The stream is not given up.
	if st.Abandons != 0 {
		t.Errorf("the runtime gave %d streams up, want none", st.Abandons)
	}
	// The acknowledgement of the driver does not move while the spool is
	// full: the increments that did not fit are not durable.
	ack := st.Driver.AckPosition
	time.Sleep(200 * time.Millisecond)
	if got := p.Stats().Driver.AckPosition; got != ack {
		t.Errorf("the driver acknowledged %v while the spool was full, want %v", got, ack)
	}

	// The peer acknowledges the segments of the spool: the space is
	// released and the capture continues.
	ctx := context.Background()
	seq := p.Stats().Spool.DurableSeq
	if err := p.sp.SetPeerAck(ctx, "peer-1", p.sp.Epoch(), seq); err != nil {
		t.Fatalf("set the peer ack: %v", err)
	}
	if _, err := p.sp.GC(ctx, p.sp.Epoch(), seq); err != nil {
		t.Fatalf("collect the segments: %v", err)
	}
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > st.CapturedSeq }) {
		t.Errorf("the runtime captured %d transactions, want more than %d", p.Stats().CapturedSeq, st.CapturedSeq)
	}
	// The spool has room again: the failure of the spool is over. The time
	// of the failure stays.
	if !waitFor(t, func() bool { return p.Stats().LastError == "" }) {
		t.Errorf("the runtime reports the failure %q although the spool has room again", p.Stats().LastError)
	}
	if p.Stats().LastErrorAt.IsZero() {
		t.Error("the runtime does not remember when the spool was full")
	}
}

// TestTheFailureOfTheSnapshotStaysWhenTheCaptureWorks checks that a capture
// that works does not clear the failure of a snapshot that did not come out.
//
// The failure belongs to the operation it happened in: a capture that works
// says nothing about the snapshots.
func TestTheFailureOfTheSnapshotStaysWhenTheCaptureWorks(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)

	// The snapshot of a peer did not come out.
	p.fail(sourceSnapshot, errors.New("the snapshot did not come out"))
	if st := p.Stats(); st.LastError == "" {
		t.Fatal("the runtime does not report the failure of the snapshot")
	}

	// The capture works: the failure of the snapshot stays.
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq > 0 }) {
		t.Fatal("the runtime did not capture the increment")
	}
	st := p.Stats()
	if !strings.Contains(st.LastError, "the snapshot did not come out") {
		t.Errorf("the runtime reports %q, want the failure of the snapshot", st.LastError)
	}
	if st.LastErrorAt.IsZero() {
		t.Error("the runtime does not remember when the snapshot failed")
	}
}

// TestCaptureResumesAfterARestart checks that the runtime does not write the
// transactions that the spool holds already.
func TestCaptureResumesAfterARestart(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	d, path := newTestDriver(t, dir)
	cfg.Driver = d

	// The connection of the test keeps the log of the primary database
	// alive, the driver hands out its increments again after the restart.
	keep, err := sql.Open("sqlite3", path+"?_journal_mode=WAL")
	if err != nil {
		t.Fatalf("open the connection: %v", err)
	}
	keep.SetMaxIdleConns(1)
	defer keep.Close()
	if err := keep.Ping(); err != nil {
		t.Fatalf("ping: %v", err)
	}

	p := startPeer(t, cfg)
	createTable(t, d)
	for _, v := range []string{"a", "b"} {
		insert(t, d, v)
	}
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 3 }) {
		t.Fatalf("the runtime captured %d transactions, want 3", p.Stats().CapturedSeq)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close the driver: %v", err)
	}

	// The runtime and the driver start again on the same database and the
	// same spool.
	d2 := reopenTestDriver(t, path)
	cfg.Driver = d2

	p2 := startPeer(t, cfg)
	insert(t, d2, "c")

	if !waitFor(t, func() bool { return p2.Stats().CapturedSeq >= 4 }) {
		t.Fatalf("the runtime captured %d transactions, want 4", p2.Stats().CapturedSeq)
	}
	txs := segmentTxs(t, cfg.Spool.Root)
	if len(txs) != 4 {
		t.Fatalf("the spool holds %d transactions, want 4", len(txs))
	}
	for i, tx := range txs {
		if tx.Seq != uint64(i+1) {
			t.Fatalf("the transaction %d has the sequence number %d, want %d", i, tx.Seq, i+1)
		}
	}
}

// TestCaptureKeepsTheTransactionsThatCouldNotBeWritten checks that the
// runtime does not lose the increments when the write into the spool fails.
//
// The driver hands out the increments of a round only once. A transaction
// that could not be written has to be kept, otherwise the stream continues
// without it and the peers diverge from the primary database.
func TestCaptureKeepsTheTransactionsThatCouldNotBeWritten(t *testing.T) {
	dir := t.TempDir()
	cfg := streamConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return len(segmentTxs(t, cfg.Spool.Root)) >= 2 }) {
		t.Fatalf("the spool holds %d transactions, want 2", len(segmentTxs(t, cfg.Spool.Root)))
	}

	// The spool cannot write its segments any more.
	tmp := filepath.Join(cfg.Spool.Root, testDatabaseID, "tmp")
	if err := os.Chmod(tmp, 0o555); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	insert(t, d, "b")

	// The runtime reports the failure.
	if !waitFor(t, func() bool { return p.Stats().LastError != "" }) {
		t.Fatal("the runtime did not report the failure of the write")
	}

	// The spool can write again.
	if err := os.Chmod(tmp, 0o755); err != nil {
		t.Fatalf("chmod: %v", err)
	}

	// The increments that could not be written are in the spool.
	if !waitFor(t, func() bool { return len(segmentTxs(t, cfg.Spool.Root)) >= 3 }) {
		t.Fatalf("the spool holds %d transactions, want 3", len(segmentTxs(t, cfg.Spool.Root)))
	}
	for i, tx := range segmentTxs(t, cfg.Spool.Root) {
		if tx.Seq != uint64(i+1) {
			t.Fatalf("the transaction %d has the sequence number %d, want %d", i, tx.Seq, i+1)
		}
	}
}

// TestSuspendStandsTheCaptureStill checks that no increment enters the spool
// while the capture is suspended.
func TestSuspendStandsTheCaptureStill(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 2 }) {
		t.Fatalf("the runtime captured %d transactions, want 2", p.Stats().CapturedSeq)
	}

	resume, err := p.Suspend(context.Background())
	if err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	insert(t, d, "b")
	time.Sleep(200 * time.Millisecond)
	if got := p.Stats().CapturedSeq; got != 2 {
		t.Errorf("the runtime captured %d transactions while it was suspended, want 2", got)
	}

	resume()
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 3 }) {
		t.Errorf("the runtime captured %d transactions after the resume, want 3", p.Stats().CapturedSeq)
	}
}

// TestSuspendCountsItsCallers checks that the capture continues only when
// every caller that suspended it resumed.
func TestSuspendCountsItsCallers(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 2 }) {
		t.Fatalf("the runtime captured %d transactions, want 2", p.Stats().CapturedSeq)
	}

	first, err := p.Suspend(context.Background())
	if err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	second, err := p.Suspend(context.Background())
	if err != nil {
		t.Fatalf("Suspend: %v", err)
	}

	// The capture stands still until every caller resumed.
	first()
	insert(t, d, "b")
	time.Sleep(200 * time.Millisecond)
	if got := p.Stats().CapturedSeq; got != 2 {
		t.Errorf("the runtime captured %d transactions, want 2", got)
	}

	second()
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 3 }) {
		t.Errorf("the runtime captured %d transactions after the resume, want 3", p.Stats().CapturedSeq)
	}
}

// TestStatsReportTheStateOfTheRuntime checks that the runtime reports the
// threshold of the collection and the state of the log.
func TestStatsReportTheStateOfTheRuntime(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 2 }) {
		t.Fatalf("the runtime captured %d transactions, want 2", p.Stats().CapturedSeq)
	}

	// No peer holds the stream back: the threshold of the collection is the
	// durable sequence number and the runtime lags nothing.
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.CapturedSeq > 0 && st.PeerSeq == st.CapturedSeq && st.LagSeq == 0
	}) {
		t.Errorf("the threshold is %d, the runtime captured %d transactions and lags %d",
			p.Stats().PeerSeq, p.Stats().CapturedSeq, p.Stats().LagSeq)
	}
	if st := p.Stats(); st.Driver.Generation.Salt1 == 0 {
		t.Error("the runtime does not report the generation of the log")
	}
}

// TestTheStatsShowThePendingWorkOfTheSpool checks that the statistics report
// the work the spool holds: the segments that are not published yet.
func TestTheStatsShowThePendingWorkOfTheSpool(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	// The spool publishes the segments in batches: the work waits for the
	// barrier.
	cfg.Spool.Mode = spool.ModeNormal
	cfg.Spool.SyncInterval = time.Hour
	// The barrier is due as soon as a segment waits for it.
	cfg.Spool.SyncBytes = 1
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p := startPeer(t, cfg)
	createTable(t, d)

	// The segments cannot be published: the directory of the segments is
	// read-only. The runtime serves the peer by now: the stream of the
	// segments starts over when the first peer connects and the spool has
	// to be able to empty itself then.
	segments := filepath.Join(cfg.Spool.Root, testDatabaseID, "segments")
	if err := os.Chmod(segments, 0o555); err != nil {
		t.Fatalf("make the directory of the segments read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(segments, 0o755) })

	insert(t, d, "a")

	// The segment waits for the barrier: the spool holds the work and the
	// barrier is due.
	if !waitFor(t, func() bool {
		pending := p.Stats().Pending
		return pending.Segments > 0 && pending.Due
	}) {
		t.Fatalf("the statistics report no pending work: %+v", p.Stats().Pending)
	}
	pending := p.Stats().Pending
	if pending.Bytes <= 0 {
		t.Errorf("the pending work holds %d bytes, want more than 0", pending.Bytes)
	}
	if pending.Age <= 0 {
		t.Errorf("the pending work is %v old, want more than 0", pending.Age)
	}
}

// TestTheRuntimeRepairsABrokenStream checks that the runtime starts a new
// stream when the driver could not capture the increments of a new generation
// of the log.
func TestTheRuntimeRepairsABrokenStream(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p, addr := startPeerAt(t, cfg)
	epoch := p.Stats().Spool.Epoch
	startTestPeer(t, cfg, "peer-1", &peerSink{epoch: epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return p.Stats().Capturing }) {
		t.Fatal("the peer did not take the baseline")
	}
	createTable(t, d)
	insert(t, d, "a")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 2 }) {
		t.Fatalf("the runtime captured %d transactions, want 2", p.Stats().CapturedSeq)
	}

	// The stream of the segments is broken: the driver reports that a new
	// snapshot is needed.
	p.handleRoundError(context.Background(), driver.ErrSnapshotRequired)

	st := p.Stats()
	if st.Spool.Epoch != epoch+1 {
		t.Errorf("the epoch of the spool is %d, want %d", st.Spool.Epoch, epoch+1)
	}
	if !st.SnapshotRequired {
		t.Error("the runtime does not report that the peers need a new baseline")
	}
	if st.CapturedSeq != 0 {
		t.Errorf("the spool holds %d transactions, want 0", st.CapturedSeq)
	}
	if st.Spool.Segments != 0 {
		t.Errorf("the spool holds %d segments, want 0", st.Spool.Segments)
	}
	// The stream has no baseline: the capture is closed.
	if st.Capturing {
		t.Error("the runtime captures without a baseline")
	}
	// The stream does not grow while it has no baseline.
	insert(t, d, "c")
	time.Sleep(200 * time.Millisecond)
	if got := p.Stats().CapturedSeq; got != 0 {
		t.Errorf("the runtime captured %d transactions, want none", got)
	}

	// The capture continues after the baseline that the peer takes.
	startTestPeer(t, cfg, "peer-2", &peerSink{epoch: st.Spool.Epoch, limit: math.MaxUint64}, addr)
	if !waitFor(t, func() bool { return p.Stats().Capturing }) {
		t.Fatal("the runtime does not capture after the baseline")
	}
	// The peers do not need a new baseline any more. The capture opens
	// while the anchor is produced: the runtime forgets that the peers
	// need a new baseline when the anchor is complete.
	if !waitFor(t, func() bool {
		st := p.Stats()
		return !st.SnapshotRequired && st.SnapshotReason == ""
	}) {
		t.Errorf("the runtime still asks for a new baseline: %+v", p.Stats())
	}
	insert(t, d, "b")
	if !waitFor(t, func() bool { return p.Stats().CapturedSeq >= 1 }) {
		t.Errorf("the runtime captured %d transactions after the repair, want 1", p.Stats().CapturedSeq)
	}
}

// TestTheRuntimeDoesNotCloseTheDriver checks that the driver belongs to the
// application.
func TestTheRuntimeDoesNotCloseTheDriver(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d

	p, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// The driver still works: its control connection answers the checkpoint.
	if _, err := d.Checkpoint(context.Background()); err != nil {
		t.Fatalf("the driver was closed with the runtime: %v", err)
	}
}

// TestTheRuntimeRejectsAnUnknownMode checks that the runtime does not open a
// spool that it cannot serve.
func TestTheRuntimeRejectsAnUnknownMode(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Driver, _ = newTestDriver(t, dir)
	cfg.Spool.Mode = spool.Mode(42)

	_, err := Open(context.Background(), cfg)
	if err == nil {
		t.Fatal("the runtime opened a spool with an unknown mode")
	}
	if !strings.Contains(err.Error(), "mode") {
		t.Errorf("the error %q does not name the mode", err)
	}
}

// TestTheRuntimeFillsTheSpoolDirectory checks that the spool of the runtime
// lives in the directory of the configuration.
func TestTheRuntimeFillsTheSpoolDirectory(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Driver, _ = newTestDriver(t, dir)

	p := startPeer(t, cfg)
	if _, err := os.Stat(filepath.Join(cfg.Spool.Root, testDatabaseID)); err != nil {
		t.Errorf("the spool does not live in %s: %v", cfg.Spool.Root, err)
	}
	p.Stats()
}

// TestTheStatsReportTheConnectionOfThePeer checks that the statistics of
// the runtime tell whether a peer is on the line and how many sessions it
// accepted.
func TestTheStatsReportTheConnectionOfThePeer(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)
	if p.Stats().Connected {
		t.Error("the runtime is connected before a peer showed up")
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pcfg := cfg.Protocol
	pcfg.PeerID = "peer-1"
	b, err := protocol.NewPeer(pcfg, &testSink{epoch: streamEpoch(p)})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	go b.Run(ctx, addr)

	if !waitFor(t, func() bool { return p.Stats().Connected }) {
		t.Fatal("the runtime does not see the peer")
	}
	if p.Stats().Sessions != 1 {
		t.Errorf("the runtime accepted %d sessions, want 1", p.Stats().Sessions)
	}

	// The peer goes away.
	cancel()
	if !waitFor(t, func() bool { return !p.Stats().Connected }) {
		t.Fatal("the runtime still sees the peer")
	}
}

// TestTheStatsCountTheResyncsOfTheRuntime checks that the statistics of the
// runtime count the resyncs the source asked the peers for.
func TestTheStatsCountTheResyncsOfTheRuntime(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	d, _ := newTestDriver(t, dir)
	cfg.Driver = d
	createTable(t, d)

	p, addr := startPeerAt(t, cfg)

	// The peer belongs to another generation of the stream: the source
	// asks it for a new baseline.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pcfg := cfg.Protocol
	pcfg.PeerID = "peer-1"
	b, err := protocol.NewPeer(pcfg, &testSink{epoch: streamEpoch(p) + 1})
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	go b.Run(ctx, addr)

	if !waitFor(t, func() bool { return p.Stats().Resyncs == 1 }) {
		t.Errorf("the runtime asked for %d resyncs, want 1", p.Stats().Resyncs)
	}
}
