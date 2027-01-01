package protocol

import (
	"context"
	"errors"
	"testing"
)

// TestTheSourceCallsThePeerConnectedBeforeItAnswers checks that the source
// tells its owner that a peer connected before it answers the handshake.
//
// The epoch of the answer is the epoch the callback left behind: a peer that
// needs a baseline gets the epoch of the stream that follows it and does not
// need a resync of its own.
func TestTheSourceCallsThePeerConnectedBeforeItAnswers(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	var called string
	cfg.OnPeerConnected = func(ctx context.Context, peerID string, mode Mode) error {
		called = peerID
		// The callback raises the epoch of the stream.
		src.setEpoch(src.Epoch() + 1)
		return nil
	}
	addr, _, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	hello := testHello(t, cfg, testToken)
	// The peer has no baseline: it asks for a snapshot and the epoch of
	// its stream says nothing.
	hello.NeedsSnapshot = true
	hello.Lanes = 1
	cl.write(signHello(hello, testToken))

	typ, payload, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgHelloAck {
		t.Fatalf("the first message is %s, want HELLO_ACK", typ)
	}
	if called != "peer-1" {
		t.Errorf("the callback was called for %q, want peer-1", called)
	}
	ack, err := decodeHelloAck(payload)
	if err != nil {
		t.Fatalf("decodeHelloAck: %v", err)
	}
	if ack.Epoch != 1 {
		t.Errorf("the answer carries the epoch %d, want the epoch 1 of the callback", ack.Epoch)
	}
}

// TestTheSourceEndsTheHandshakeWhenTheCallbackFails checks that a source
// that is not ready does not serve the peer.
func TestTheSourceEndsTheHandshakeWhenTheCallbackFails(t *testing.T) {
	cfg := testConfig(t)
	src := &fakeSource{}
	cfg.OnPeerConnected = func(ctx context.Context, peerID string, mode Mode) error {
		return errors.New("the source is not ready")
	}
	addr, _, _ := startSource(t, cfg, src)

	cl := dialClient(t, addr)
	cl.write(testHello(t, cfg, testToken))

	typ, _, err := cl.read()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != MsgError {
		t.Fatalf("the first message is %s, want ERROR", typ)
	}
}
