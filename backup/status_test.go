package backup

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/internal/cli"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestTheStatusReportsTheStagedProgressWhileTheVerificationBlocks checks that
// the status file keeps updating every second with the installation stage and
// the staged progress while the integrity check is blocked.
func TestTheStatusReportsTheStagedProgressWhileTheVerificationBlocks(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	cfg.Verify = true
	gate := newTestGate(t, nil)
	cfg.CheckIntegrity = gate.hook
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{epoch: 3}
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr, _ := startSourcePeer(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	gate.wait(t)
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.InstallStage == StageVerifying && st.Verifying
	}) {
		t.Fatalf("the backup is not verifying the baseline: %+v", p.Stats())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	statusPath := cli.StatusPath(root, cfg.Protocol.DatabaseID)
	go func() {
		defer close(done)
		cli.Report(ctx, statusPath, "test", p.Stats, func(st Stats) string { return st.LastError })
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the reporter did not stop")
		}
	}()

	waitStatus := func(seq uint64) Stats {
		t.Helper()
		var got Stats
		if !waitFor(t, func() bool {
			b, err := os.ReadFile(statusPath)
			if err != nil {
				return false
			}
			var st Stats
			if err := json.Unmarshal(b, &st); err != nil {
				return false
			}
			got = st
			return st.InstallStage == StageVerifying && st.Verifying &&
				st.StagedSeq == seq && st.StagingBytes > 0 && st.AppliedSeq == 0
		}) {
			t.Fatalf("the status file does not report the staged sequence number %d while the verification is blocked: %+v", seq, got)
		}
		return got
	}

	write(t, primary, "second")
	src.add(protocol.Segment{
		SeqStart: 11, SeqEnd: 11, Epoch: 3,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 3, 11, transaction(t, primary, 11)),
	})
	if !waitFor(t, func() bool { return p.Stats().StagedSeq == 11 }) {
		t.Fatalf("the backup staged %+v, want 11", p.Stats())
	}
	first := waitStatus(11)
	if first.VerifyError != "" {
		t.Errorf("the verification error is %q, want none", first.VerifyError)
	}

	write(t, primary, "third")
	src.add(protocol.Segment{
		SeqStart: 12, SeqEnd: 12, Epoch: 3,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 3, 12, transaction(t, primary, 12)),
	})
	if !waitFor(t, func() bool { return p.Stats().StagedSeq == 12 }) {
		t.Fatalf("the backup staged %+v, want 12", p.Stats())
	}
	second := waitStatus(12)
	if second.StagingBytes <= first.StagingBytes {
		t.Errorf("the staging bytes of the status did not grow from %d to %d", first.StagingBytes, second.StagingBytes)
	}
}
