package protocol

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// sealingSink is a snapshot sink that seals a snapshot instead of committing
// it at once.
type sealingSink struct {
	*fakeSink
}

// SealSnapshot records the seal of the snapshot and takes its baseline.
func (s *sealingSink) SealSnapshot(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapCommitted = true
	s.needsSnapshot = false
	s.applied = s.snapMeta.BaselineSeq
	s.epoch = s.snapMeta.Epoch
	s.events = append(s.events, "seal")
	return nil
}

// TestPeerSealsTheSnapshotAndContinuesWithTheStream checks that the protocol
// calls SealSnapshot instead of CommitSnapshot and opens the stream session
// right after the seal.
func TestPeerSealsTheSnapshotAndContinuesWithTheStream(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 20 * time.Millisecond
	src := &fakeSource{}
	src.setEpoch(3)
	provider := testProvider(cfg, 3, 7, []byte("the bytes of the snapshot"))
	sink := &sealingSink{fakeSink: &fakeSink{needsSnapshot: true}}
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)
	startPeer(t, cfg, sink, addr)

	if !waitFor(t, 5*time.Second, func() bool { return sink.installed() }) {
		t.Fatalf("the sink did not seal the snapshot, the events are %v", sink.eventList())
	}
	events := sink.eventList()
	if !slices.Contains(events, "seal") {
		t.Errorf("the events are %v, want the seal of the snapshot", events)
	}
	if slices.Contains(events, "commit") {
		t.Errorf("the events are %v, the sealed sink committed the snapshot", events)
	}
	meta, data := sink.snapshot()
	if meta.BaselineSeq != 7 || meta.Epoch != 3 {
		t.Errorf("the manifest names the baseline %d and epoch %d, want 7 and 3", meta.BaselineSeq, meta.Epoch)
	}
	if string(data) != "the bytes of the snapshot" {
		t.Errorf("the sink received %q, want the bytes of the snapshot", data)
	}

	// The stream continues after the baseline at once.
	src.add(Segment{SeqStart: 8, SeqEnd: 9, Bytes: testSegment(t, cfg.DatabaseID, 3, 8, 2)})
	if !waitFor(t, 5*time.Second, func() bool { return len(sink.seqs()) == 2 }) {
		t.Fatalf("the sink applied %v, want the transactions 8 and 9", sink.seqs())
	}
	if seqs := sink.seqs(); !slices.Equal(seqs, []uint64{8, 9}) {
		t.Errorf("the sink applied %v, want the transactions 8 and 9", seqs)
	}
}

// abortingSink is a sink that can end its session because it needs a new
// baseline.
type abortingSink struct {
	*fakeSink
	abort chan struct{}
	once  sync.Once
}

// Abort returns the channel that ends the session.
func (s *abortingSink) Abort() <-chan struct{} { return s.abort }

// closeAbort closes the abort channel once.
func (s *abortingSink) closeAbort() {
	s.once.Do(func() { close(s.abort) })
}

// TestPeerEndsTheSessionWhenTheSinkAborts checks that closing the abort
// channel ends the running session with ErrResyncRequired.
func TestPeerEndsTheSessionWhenTheSinkAborts(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 20 * time.Millisecond
	srv := newTestServer(t, cfg)
	sink := &abortingSink{fakeSink: &fakeSink{}, abort: make(chan struct{})}
	b, err := NewPeer(cfg, sink)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- b.Run(ctx, srv.addr()) }()
	if !waitFor(t, 5*time.Second, func() bool { return srv.helloCount() == 1 }) {
		t.Fatal("the peer did not open the session")
	}
	sink.closeAbort()
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrResyncRequired) {
			t.Fatalf("the run returned %v, want ErrResyncRequired", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session did not end after the sink aborted")
	}
}

// TestPeerDoesNotDialWhenTheSinkAlreadyAborted checks that a closed abort
// channel ends the run before a connection is opened.
func TestPeerDoesNotDialWhenTheSinkAlreadyAborted(t *testing.T) {
	cfg := testConfig(t)
	cfg.BackoffMin = 20 * time.Millisecond
	srv := newTestServer(t, cfg)
	sink := &abortingSink{fakeSink: &fakeSink{}, abort: make(chan struct{})}
	sink.closeAbort()
	b, err := NewPeer(cfg, sink)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = b.Run(ctx, srv.addr())
	if !errors.Is(err, ErrResyncRequired) {
		t.Fatalf("the run returned %v, want ErrResyncRequired", err)
	}
	if got := srv.helloCount(); got != 0 {
		t.Errorf("the peer dialed %d times, want none", got)
	}
	if got := b.Attempts(); got != 0 {
		t.Errorf("the peer counted %d attempts, want none", got)
	}
}
