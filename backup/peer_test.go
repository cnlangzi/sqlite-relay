package backup

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
	"github.com/cnlangzi/sqlite-relay/segment"
)

// startSource starts a source that serves its listener.
//
// It returns the address of the listener.
func startSource(t *testing.T, cfg Config, src protocol.SegmentSource, provider protocol.SnapshotProvider) string {
	t.Helper()
	addr, _ := startSourcePeer(t, cfg, src, provider)
	return addr
}

// startSourcePeer starts a source and returns its listener and its protocol
// source.
func startSourcePeer(t *testing.T, cfg Config, src protocol.SegmentSource, provider protocol.SnapshotProvider) (string, *protocol.Source) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s, err := protocol.NewSourceWithSnapshot(cfg.Protocol, src, provider)
	if err != nil {
		t.Fatalf("NewSourceWithSnapshot: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go s.Serve(ctx, ln)
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String(), s
}

// startPeer opens a backup and lets it run.
//
// The cleanup waits for the peer to stop: the peer writes into its
// directory, the removal of the directory must not race with it.
func startPeer(t *testing.T, cfg Config, addr string) *Peer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	p, err := Open(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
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

// testSnapshotProvider returns a provider that sends the bytes of a
// database as the snapshot of the source.
func testSnapshotProvider(t *testing.T, path, databaseID string, epoch, baseline uint64) *fakeProvider {
	t.Helper()
	return &fakeProvider{
		meta: protocol.SnapshotMeta{
			FormatVersion: 1,
			DatabaseID:    segment.DatabaseID(databaseID),
			StreamID:      1,
			Epoch:         epoch,
			BaselineSeq:   baseline,
			PageSize:      testPageSize,
		},
		data: mustRead(t, path),
	}
}

func TestPeerInstallsTheSnapshotAndAppliesTheStream(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	// The backup takes the snapshot as its baseline.
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}
	if p.Stats().Epoch != 3 {
		t.Errorf("the epoch of the backup is %d, want 3", p.Stats().Epoch)
	}
	backup := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if rows := query(t, backup); len(rows) != 1 || rows[0] != "first" {
		t.Errorf("the backup holds %v, want the rows of the snapshot", rows)
	}

	// The stream that follows the baseline is applied.
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 11 }) {
		t.Fatalf("the backup applied the sequence number %d, want 11", p.Stats().AppliedSeq)
	}
	if rows := query(t, backup); len(rows) != 2 {
		t.Errorf("the backup holds %v, want the rows of the primary", rows)
	}
}

func TestPeerDoesNotTouchTheDatabaseWhileItIsPaused(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Pause(ctx); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if p.Stats().State != StatePaused {
		t.Errorf("the state of the backup is %q, want %q", p.Stats().State, StatePaused)
	}
	backup := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	before, err := os.Stat(backup)
	if err != nil {
		t.Fatalf("stat the backup: %v", err)
	}
	sum := checksum(t, backup)

	// The source keeps capturing, the backup does not touch its database.
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	time.Sleep(500 * time.Millisecond)
	after, err := os.Stat(backup)
	if err != nil {
		t.Fatalf("stat the backup: %v", err)
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Error("the backup database was written while the backup was paused")
	}
	if checksum(t, backup) != sum {
		t.Error("the content of the backup database changed while the backup was paused")
	}
	// The business may read the backup database while the backup is paused.
	if rows := query(t, backup); len(rows) != 1 {
		t.Errorf("the backup holds %v, want the rows of the snapshot", rows)
	}

	// The resume brings the backup back to the stream.
	if err := p.Resume(ctx); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 11 }) {
		t.Fatalf("the backup applied the sequence number %d, want 11", p.Stats().AppliedSeq)
	}
	if rows := query(t, backup); len(rows) != 2 {
		t.Errorf("the backup holds %v, want the rows of the primary", rows)
	}
}

func TestPeerAsksForANewSnapshotWhenTheStreamIsBroken(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	// The stream of the source is reset, the epoch of the source changes.
	src.mu.Lock()
	src.epoch = 5
	src.mu.Unlock()
	provider.mu.Lock()
	provider.meta.Epoch = 5
	provider.meta.BaselineSeq = 20
	provider.mu.Unlock()

	// The segment of the new stream does not belong to the stream of the
	// backup, the backup asks for a new snapshot.
	write(t, primary, "second")
	tx := transaction(t, primary, 21)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 5, 21, tx)
	src.add(protocol.Segment{SeqStart: 21, SeqEnd: 21, Epoch: 5, Bytes: seg})

	// The backup takes the new baseline. The segment that follows it may
	// already be applied when the baseline is noticed.
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq >= 20 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 20", p.Stats().AppliedSeq)
	}
	if p.Stats().Epoch != 5 {
		t.Errorf("the epoch of the backup is %d, want 5", p.Stats().Epoch)
	}
	if p.Stats().SnapshotRequired == 0 {
		t.Error("the backup did not ask for a snapshot")
	}
	// The backup holds a new baseline: the failure of the old one is over.
	// The time of the failure stays.
	if !waitFor(t, func() bool { return p.Stats().LastError == "" }) {
		t.Errorf("the backup holds the failure %q although it holds a new baseline", p.Stats().LastError)
	}
	if p.Stats().LastErrorAt.IsZero() {
		t.Error("the backup does not remember when the baseline broke")
	}
}

func TestPeerStaysResumableWhenTheSourceDoesNotAnswerThePause(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{epoch: 3, block: make(chan struct{})}
	t.Cleanup(func() { close(src.block) })
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	// The ordinary session is on the line before the pause is asked for:
	// the source does not answer it while its send loop is held.
	if !waitFor(t, func() bool { return p.Stats().Connected }) {
		t.Fatal("the backup did not open the session of the stream after the baseline")
	}
	// The source does not answer the pause: its send loop is held.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := p.Pause(ctx); err == nil {
		t.Fatal("the pause did not fail although the source did not answer")
	}
	// The backup is paused and it can be resumed: the resume puts the
	// source and the backup back in sync.
	if p.Stats().State != StatePaused {
		t.Errorf("the state of the backup is %q, want %q", p.Stats().State, StatePaused)
	}
	if err := p.Resume(context.Background()); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if p.Stats().State != StateSyncing {
		t.Errorf("the state of the backup is %q, want %q", p.Stats().State, StateSyncing)
	}
}

// TestPeerKeepsThePauseAcrossARestart checks that a backup that was paused
// does not touch its database after a restart.
//
// The database belongs to the business while the backup is paused: the relay
// may not write it, it may not open it and it may not fail because of the
// files the business leaves behind.
func TestPeerKeepsThePauseAcrossARestart(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{epoch: 3}
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	go p.Run(ctx, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	pauseCtx, pauseCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer pauseCancel()
	if err := p.Pause(pauseCtx); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if p.Stats().State != StatePaused {
		t.Errorf("the state of the backup is %q, want %q", p.Stats().State, StatePaused)
	}

	backup := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	before, err := os.Stat(backup)
	if err != nil {
		t.Fatalf("stat the backup: %v", err)
	}
	sum := checksum(t, backup)

	// The business opens the backup database and leaves a journal behind.
	if err := os.WriteFile(backup+"-journal", []byte("the journal of the business"), 0o644); err != nil {
		t.Fatalf("write the journal: %v", err)
	}

	// The process dies and starts again.
	cancel()

	p2, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if p2.Stats().State != StatePaused {
		t.Errorf("the state of the backup is %q, want %q", p2.Stats().State, StatePaused)
	}
	after, err := os.Stat(backup)
	if err != nil {
		t.Fatalf("stat the backup: %v", err)
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Error("the backup database was written while the backup was paused")
	}
	if checksum(t, backup) != sum {
		t.Error("the content of the backup database changed while the backup was paused")
	}

	// The backup starts again and tells the source about the pause.
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	go p2.Run(runCtx, addr)

	// The source stops asking for the segments when the pause is active.
	calls := waitForStable(t, src.callCount)

	// The source does not push the segments of the stream any more.
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	time.Sleep(500 * time.Millisecond)
	if got := src.callCount(); got != calls {
		t.Errorf("the source asked for the segments %d times, want %d", got, calls)
	}
	if p2.Stats().AppliedSeq != 10 {
		t.Errorf("the backup applied the sequence number %d, want 10", p2.Stats().AppliedSeq)
	}

	// The business closes the backup database again.
	if err := os.Remove(backup + "-journal"); err != nil {
		t.Fatalf("remove the journal: %v", err)
	}
	if err := p2.Resume(pauseCtx); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if p2.Stats().State != StateSyncing {
		t.Errorf("the state of the backup is %q, want %q", p2.Stats().State, StateSyncing)
	}
	if !waitFor(t, func() bool { return p2.Stats().AppliedSeq == 11 }) {
		t.Fatalf("the backup applied the sequence number %d, want 11", p2.Stats().AppliedSeq)
	}
	if rows := query(t, backup); len(rows) != 2 {
		t.Errorf("the backup holds %v, want the rows of the primary", rows)
	}
}

func TestPeerRefusesToResumeWhileTheBusinessHoldsTheDatabase(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Pause(ctx); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	// The business opened the backup database and left a journal behind.
	backup := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if err := os.WriteFile(backup+"-journal", []byte("the journal of the business"), 0o644); err != nil {
		t.Fatalf("write the journal: %v", err)
	}
	if err := p.Resume(ctx); err == nil {
		t.Fatal("the backup resumed while the business held the database")
	}
}

// TestTheStatsReportTheConnectionOfTheSource checks that the statistics of
// the backup tell whether the source is on the line and how many connections
// the backup opened.
func TestTheStatsReportTheConnectionOfTheSource(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 && p.Stats().Connected }) {
		t.Fatalf("the backup did not connect with the baseline: %+v", p.Stats())
	}
	// One connection per lane of the snapshot and one for the stream that
	// follows the baseline.
	if p.Stats().Attempts != 9 {
		t.Errorf("the backup opened %d connections, want 9", p.Stats().Attempts)
	}
}

// TestTheStatsCountTheApplyErrors checks that the statistics of the backup
// count the transactions that could not be applied.
func TestTheStatsCountTheApplyErrors(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	// The transaction holds a page that the database of the backup does not
	// have: it cannot be applied.
	tx := segment.Tx{
		Seq:         11,
		CommitPages: 1,
		Pages:       []segment.Page{{Pgno: 2, Data: make([]byte, testPageSize)}},
	}
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	if !waitFor(t, func() bool { return p.Stats().ApplyErrors == 1 }) {
		t.Errorf("the backup counted %d apply errors, want 1", p.Stats().ApplyErrors)
	}
}

// TestTheStatsCountTheCorruptSegments checks that the statistics of the
// backup count the segments that did not hold what they said.
func TestTheStatsCountTheCorruptSegments(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{}
	src.epoch = 3
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr := startSource(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)
	if !waitFor(t, func() bool { return p.Stats().AppliedSeq == 10 }) {
		t.Fatalf("the backup applied the sequence number %d, want the baseline 10", p.Stats().AppliedSeq)
	}

	// A segment whose payload does not hold what it says.
	write(t, primary, "second")
	tx := transaction(t, primary, 11)
	seg := testSegment(t, cfg.Protocol.DatabaseID, 3, 11, tx)
	seg[len(seg)-40] ^= 0xff
	src.add(protocol.Segment{SeqStart: 11, SeqEnd: 11, Epoch: 3, Bytes: seg})
	if !waitFor(t, func() bool { return p.Stats().CorruptSegments == 1 }) {
		t.Errorf("the backup counted %d corrupt segments, want 1", p.Stats().CorruptSegments)
	}
}
