package protocol

import (
	"bytes"
	"testing"
	"time"
)

func TestConfigValidation(t *testing.T) {
	cfg := testConfig(t)
	if _, err := NewSource(cfg, &fakeSource{}); err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	if _, err := NewPeer(cfg, &fakeSink{}); err != nil {
		t.Fatalf("NewPeer: %v", err)
	}

	// The token file and the database have no default, a source and a
	// peer without them cannot work.
	cfg = testConfig(t)
	cfg.TokenFile = ""
	if _, err := NewSource(cfg, &fakeSource{}); err == nil {
		t.Error("a source without a token file was accepted")
	}
	cfg = testConfig(t)
	cfg.DatabaseID = ""
	if _, err := NewPeer(cfg, &fakeSink{}); err == nil {
		t.Error("a peer without a database was accepted")
	}

	// A connection that dies before the first heartbeat is not a
	// configuration that works.
	cfg = testConfig(t)
	cfg.HeartbeatInterval = 10 * time.Second
	cfg.IdleTimeout = 5 * time.Second
	if _, err := NewSource(cfg, &fakeSource{}); err == nil {
		t.Error("a source with an idle timeout below the heartbeat interval was accepted")
	}

	// A name of a peer that does not fit into the hello is refused
	// instead of being cut.
	cfg = testConfig(t)
	cfg.PeerID = string(bytes.Repeat([]byte("b"), MaxPeerIDLen+1))
	if _, err := NewPeer(cfg, &fakeSink{}); err == nil {
		t.Error("a peer with a long name was accepted")
	}

	// The number of the lanes of a snapshot download is bounded: a
	// configuration outside the bounds does not work.
	cfg = testConfig(t)
	cfg.SnapshotLanes = 0
	if err := cfg.validate(); err == nil {
		t.Error("a configuration without snapshot lanes was accepted")
	}
	for _, lanes := range []int{-1, MaxSnapshotLanes + 1} {
		cfg = testConfig(t)
		cfg.SnapshotLanes = lanes
		if _, err := NewSource(cfg, &fakeSource{}); err == nil {
			t.Errorf("a source with %d snapshot lanes was accepted", lanes)
		}
		if _, err := NewPeer(cfg, &fakeSink{}); err == nil {
			t.Errorf("a peer with %d snapshot lanes was accepted", lanes)
		}
	}
	// A configuration without snapshot lanes takes the default of the
	// protocol.
	if got := (Config{}).withDefaults().SnapshotLanes; got != 8 {
		t.Errorf("the default number of snapshot lanes is %d, want 8", got)
	}
}
