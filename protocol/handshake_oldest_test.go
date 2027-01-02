package protocol

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// TestSourceEndsTheHandshakeWhenOldestSeqFails checks that an unreadable
// lowest sequence number ends the connection with an ordinary protocol error,
// not with a resync and not as a stream without a gap.
func TestSourceEndsTheHandshakeWhenOldestSeqFails(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{oldestErr: errors.New("the spool cannot be read")}
	src.add(Segment{SeqStart: 5, SeqEnd: 6, Bytes: []byte("a segment")})
	addr, source, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	cl.write(testHello(t, cfg, testToken))

	typ, payload, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgError {
		t.Fatalf("the message is %s, want ERROR", typ)
	}
	m, err := decodeError(payload)
	if err != nil {
		t.Fatalf("decodeError: %v", err)
	}
	if m.Code != CodeProtocol {
		t.Errorf("the error code is %s, want %s", m.Code, CodeProtocol)
	}
	rest := cl.readUntilClose()
	if slices.Contains(rest, MsgResyncRequired) {
		t.Error("the source sent a resync for an unreadable lowest sequence number")
	}
	if names := source.ConnectedPeers(); len(names) != 0 {
		t.Errorf("the source holds the peers %v, want none", names)
	}
	if !waitFor(t, 5*time.Second, func() bool { return source.LastError() != nil }) {
		t.Error("the source did not remember the failure of the handshake")
	}
}
