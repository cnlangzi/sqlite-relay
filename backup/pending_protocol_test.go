package backup

import (
	"path/filepath"
	"testing"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestPeerDiscardsThePendingBaselineWhenTheEpochChanges checks that a stream
// reset while the sealed snapshot is verified throws the pending baseline and
// its staged increments away: the backup takes a new baseline of the new
// epoch and stages the increments that follow it.
func TestPeerDiscardsThePendingBaselineWhenTheEpochChanges(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	cfg.Verify = true
	gate := newTestGate(t, nil)
	cfg.CheckIntegrity = gate.hook
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{epoch: 3}
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr, source := startSourcePeer(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	gate.wait(t)
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.InstallStage == StageVerifying && st.Verifying && st.StagedSeq == 10
	}) {
		t.Fatalf("the backup is not verifying the baseline: %+v", p.Stats())
	}
	write(t, primary, "second")
	src.add(protocol.Segment{
		SeqStart: 11, SeqEnd: 11, Epoch: 3,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 3, 11, transaction(t, primary, 11)),
	})
	if !waitFor(t, func() bool { return p.Stats().StagedSeq == 11 }) {
		t.Fatalf("the backup did not stage the increment of the old epoch: %+v", p.Stats())
	}

	// The stream is reset while the snapshot is still being verified. The
	// new snapshot belongs to the new epoch and the increments that follow
	// it start at its baseline.
	provider.mu.Lock()
	provider.meta.Epoch = 5
	provider.meta.BaselineSeq = 20
	provider.data = mustRead(t, primary)
	provider.mu.Unlock()
	src.mu.Lock()
	src.epoch = 5
	src.mu.Unlock()
	write(t, primary, "third")
	src.add(protocol.Segment{
		SeqStart: 21, SeqEnd: 21, Epoch: 5,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 5, 21, transaction(t, primary, 21)),
	})

	// The old pending baseline and its staging log are discarded and the
	// backup stages the increment of the new epoch while the check is held.
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.SnapshotRequired > 0 && st.Epoch == 5 &&
			st.InstallStage == StageVerifying && st.Verifying &&
			st.StagedSeq == 21 && st.AppliedSeq == 0 && st.Snapshots == 0
	}) {
		t.Fatalf("the backup did not take the new baseline: %+v", p.Stats())
	}
	if got := source.Resyncs(); got == 0 {
		t.Error("the source did not ask for a resync when the epoch changed")
	}

	gate.openGate()
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.AppliedSeq == 21 && st.StagedSeq == 0 && st.InstallStage == "" && st.Snapshots == 1
	}) {
		t.Fatalf("the backup did not install the new baseline: %+v", p.Stats())
	}
	backupPath := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if rows := query(t, backupPath); len(rows) != 3 || rows[0] != "first" || rows[1] != "second" || rows[2] != "third" {
		t.Errorf("the backup holds %v, want the three rows of the primary", rows)
	}
}

// TestPeerStagesAndReplaysWhileTheVerificationBlocks checks the wire
// behaviour of a pending baseline: the download is sealed, the stream opens
// while the integrity check is blocked, the staged increments advance the
// durable frontier that the source acknowledges, and the local assembly
// replays them once the check passes.
func TestPeerStagesAndReplaysWhileTheVerificationBlocks(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t, root)
	cfg.Verify = true
	gate := newTestGate(t, nil)
	cfg.CheckIntegrity = gate.hook
	primary := newTestDatabase(t, t.TempDir(), "primary.db", true)

	src := &fakeSource{epoch: 3}
	provider := testSnapshotProvider(t, primary, cfg.Protocol.DatabaseID, 3, 10)
	addr, source := startSourcePeer(t, cfg, src, provider)
	p := startPeer(t, cfg, addr)

	gate.wait(t)
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.InstallStage == StageVerifying && st.Verifying && st.StagedSeq == 10
	}) {
		t.Fatalf("the backup is not verifying the baseline: %+v", p.Stats())
	}

	// The increments that follow the baseline are staged while the check is
	// still blocked: the source receives the durable frontier.
	write(t, primary, "second")
	src.add(protocol.Segment{
		SeqStart: 11, SeqEnd: 11, Epoch: 3,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 3, 11, transaction(t, primary, 11)),
	})
	write(t, primary, "third")
	src.add(protocol.Segment{
		SeqStart: 12, SeqEnd: 12, Epoch: 3,
		Bytes: testSegment(t, cfg.Protocol.DatabaseID, 3, 12, transaction(t, primary, 12)),
	})
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.InstallStage == StageVerifying && st.StagedSeq == 12 && st.AppliedSeq == 0
	}) {
		t.Fatalf("the backup staged %+v, want staged 12 while verifying", p.Stats())
	}
	if !waitFor(t, func() bool { return source.PeerSeqs()["peer-1"] == 12 }) {
		t.Fatalf("the source acknowledged %v, want 12", source.PeerSeqs())
	}
	if got := source.Resyncs(); got != 0 {
		t.Errorf("the source asked for %d resyncs while the baseline was pending, want none", got)
	}

	// The verification passes: the snapshot is promoted and the staged
	// increments are replayed.
	gate.openGate()
	if !waitFor(t, func() bool {
		st := p.Stats()
		return st.AppliedSeq == 12 && st.StagedSeq == 0 && st.InstallStage == ""
	}) {
		t.Fatalf("the backup did not finish the assembly: %+v", p.Stats())
	}
	backupPath := filepath.Join(root, cfg.Protocol.DatabaseID, dbName)
	if rows := query(t, backupPath); len(rows) != 3 || rows[0] != "first" || rows[2] != "third" {
		t.Errorf("the backup holds %v, want the three rows of the primary", rows)
	}
	if got := source.PeerSeqs()["peer-1"]; got != 12 {
		t.Errorf("the source acknowledged %d after the assembly, want 12", got)
	}
}
