package protocol

import (
	"context"
	"slices"
	"testing"
	"time"
)

// TestTheFullPeerOnlyGetsASnapshot checks that a full peer receives the
// snapshot of the source and no segment of the stream.
func TestTheFullPeerOnlyGetsASnapshot(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	src.add(Segment{SeqStart: 1, SeqEnd: 3, Bytes: testSegment(t, cfg.DatabaseID, 0, 1, 3)})
	provider := testProvider(cfg, 0, 0, []byte("the bytes of the snapshot"))
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)

	cl := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	hello.Mode = ModeFull
	hello.NeedsSnapshot = true
	hello.Lanes = 1
	cl.write(signHello(hello, testToken))

	types := readTypes(t, cl, 300*time.Millisecond)
	if !slices.Contains(types, MsgSnapshotMeta) {
		t.Fatalf("the source sent %v, want a snapshot", types)
	}
	if slices.Contains(types, MsgBatch) {
		t.Errorf("the source sent %v, want no segment", types)
	}
}

// TestTheModeIsCoveredByTheCodeOfTheHello checks that a peer cannot claim
// another mode than the one it signed.
func TestTheModeIsCoveredByTheCodeOfTheHello(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	addr, _, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	// The hello was signed in the incremental mode.
	signed := signHello(hello, testToken)
	hello.Mode = ModeFull
	hello.MAC = signed.MAC
	cl.write(hello)

	typ, payload, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgError {
		t.Fatalf("the first message is %s, want ERROR", typ)
	}
	m, err := decodeError(payload)
	if err != nil {
		t.Fatalf("decodeError: %v", err)
	}
	if m.Code != CodeAuth {
		t.Errorf("the code is %s, want %s", m.Code, CodeAuth)
	}
}

// TestTheSourceRefusesAModeItDoesNotSpeak checks that a peer that claims a
// mode of its own is not served.
func TestTheSourceRefusesAModeItDoesNotSpeak(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	addr, _, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	hello.Mode = Mode(7)
	cl.write(signHello(hello, testToken))

	typ, payload, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgError {
		t.Fatalf("the first message is %s, want ERROR", typ)
	}
	m, err := decodeError(payload)
	if err != nil {
		t.Fatalf("decodeError: %v", err)
	}
	if m.Code != CodeProtocol {
		t.Errorf("the code is %s, want %s", m.Code, CodeProtocol)
	}
}

// TestThePeerRefusesAModeItDoesNotSpeak checks that a peer of a mode of its
// own does not start.
func TestThePeerRefusesAModeItDoesNotSpeak(t *testing.T) {
	cfg := testConfig(t)
	cfg.Mode = Mode(7)
	if _, err := NewPeer(cfg, &fakeSink{}); err == nil {
		t.Fatal("the peer of an unknown mode was accepted")
	}
}

// TestTheFullPeerDoesNotHoldTheStreamBack checks that the acknowledgements
// of the full peers do not count when the source looks at the stream.
func TestTheFullPeerDoesNotHoldTheStreamBack(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	src.setEpoch(1)
	provider := testProvider(cfg, 1, 0, []byte("the bytes of the snapshot"))
	addr, source, _ := startSourceWithSnapshot(t, cfg, src, provider)

	// The incremental peer applies the stream up to the sequence number 5.
	inc := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	hello.PeerID = "peer-1"
	hello.Epoch = 1
	inc.write(signHello(hello, testToken))
	if _, _, err := inc.read(); err != nil {
		t.Fatalf("read: %v", err)
	}
	inc.write(Ack{AppliedSeq: 5, Epoch: 1})

	// The full peer takes a copy of the database, it applies nothing.
	full := dialClient(t, addr)
	hello = testHello(t, cfg, testToken)
	hello.PeerID = "peer-2"
	hello.Mode = ModeFull
	hello.NeedsSnapshot = true
	hello.Lanes = 1
	full.write(signHello(hello, testToken))
	if _, _, err := full.read(); err != nil {
		t.Fatalf("read: %v", err)
	}
	full.write(Ack{AppliedSeq: 0, Epoch: 1})

	// The source knows both peers and the incremental peer applied the
	// stream up to the sequence number 5.
	if !waitFor(t, 5*time.Second, func() bool {
		return len(source.PeerAcks()) == 2 && source.PeerSeqs()["peer-1"] == 5
	}) {
		t.Fatalf("the source holds the acknowledgements %v and the sequence numbers %v", source.PeerAcks(), source.PeerSeqs())
	}
	acks := source.PeerAcks()
	modes := map[string]Mode{}
	for _, ack := range acks {
		modes[ack.ID] = ack.Mode
	}
	if modes["peer-1"] != ModeIncremental {
		t.Errorf("the mode of the incremental peer is %s, want %s", modes["peer-1"], ModeIncremental)
	}
	if modes["peer-2"] != ModeFull {
		t.Errorf("the mode of the full peer is %s, want %s", modes["peer-2"], ModeFull)
	}
	seqs := source.PeerSeqs()
	if len(seqs) != 1 {
		t.Errorf("the source holds the sequence numbers %v, want the one of the incremental peer", seqs)
	}
	if seqs["peer-1"] != 5 {
		t.Errorf("the incremental peer applied %d, want 5", seqs["peer-1"])
	}
	if got := source.AppliedSeq(); got != 5 {
		t.Errorf("the source applied %d, want 5", got)
	}
}

// TestTheSourceTellsItsOwnerTheModeOfThePeer checks that the callback of
// the source knows the mode the peer joined in.
func TestTheSourceTellsItsOwnerTheModeOfThePeer(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	var modes []Mode
	cfg.OnPeerConnected = func(ctx context.Context, peerID string, mode Mode) error {
		modes = append(modes, mode)
		return nil
	}
	addr, _, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	hello.Mode = ModeFull
	cl.write(signHello(hello, testToken))
	if _, _, err := cl.read(); err != nil {
		t.Fatalf("read: %v", err)
	}

	if len(modes) != 1 {
		t.Fatalf("the callback ran %d times, want 1", len(modes))
	}
	if modes[0] != ModeFull {
		t.Errorf("the callback got the mode %s, want %s", modes[0], ModeFull)
	}
}

// TestTheFullPeerLeavesTheSourceAloneWhenItHasNothingToFetch checks that a
// full peer whose sink wants no copy does not open a connection.
//
// A peer that is paused waits for its sink: the source does not see it and
// its statistics do not move.
func TestTheFullPeerLeavesTheSourceAloneWhenItHasNothingToFetch(t *testing.T) {
	cfg := testConfig(t)
	cfg.Mode = ModeFull
	cfg.BackoffMin = 20 * time.Millisecond
	src := &fakeSource{}
	addr, source, _ := startSource(t, cfg, src)

	// The sink of the peer wants no copy.
	startPeer(t, cfg, &fakeSink{}, addr)
	time.Sleep(300 * time.Millisecond)
	if got := source.Sessions(); got != 0 {
		t.Errorf("the source accepted %d sessions, want none", got)
	}
}

// TestTheFullPeerTakesItsCopyAndComesBack checks that a full peer installs
// the copy of the database, ends the session and comes back for the next one
// after the refresh interval.
func TestTheFullPeerTakesItsCopyAndComesBack(t *testing.T) {
	cfg := testConfig(t)
	cfg.Mode = ModeFull
	cfg.RefreshInterval = 200 * time.Millisecond
	// The delay of the attempts is longer than the refresh interval: the
	// peer that comes back for the next copy does not wait for it.
	cfg.BackoffMin = 2 * time.Second
	cfg.BackoffMax = 2 * time.Second
	src := &fakeSource{}
	provider := testProvider(cfg, 0, 0, []byte("the bytes of the snapshot"))
	addr, _, _ := startSourceWithSnapshot(t, cfg, src, provider)

	sink := &fakeSink{needsSnapshot: true}
	startPeer(t, cfg, sink, addr)

	if !waitFor(t, 5*time.Second, func() bool { return len(provider.times()) >= 2 }) {
		t.Fatalf("the source produced %d snapshots, want 2", len(provider.times()))
	}
	times := provider.times()
	gap := times[1].Sub(times[0])
	if gap < cfg.RefreshInterval {
		t.Errorf("the copies are %s apart, want at least %s", gap, cfg.RefreshInterval)
	}
	if gap >= time.Second {
		t.Errorf("the copies are %s apart, the delay of the attempts was not reset", gap)
	}
	if !sink.installed() {
		t.Error("the peer did not install the copy of the database")
	}
}

// readTypes reads the frames of the connection until it stays silent.
func readTypes(t *testing.T, cl *testClient, d time.Duration) []MessageType {
	t.Helper()
	var types []MessageType
	for {
		typ, _, err := cl.readWithin(d)
		if err != nil {
			return types
		}
		types = append(types, typ)
	}
}
