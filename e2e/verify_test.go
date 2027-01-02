//go:build e2e

package e2e

import (
	"os"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/source"
)

// TestTheBackupStagesTheIncrementsWhileTheVerificationBlocks checks that a
// slow snapshot verification does not stop the stream: the increments of the
// baseline are staged and acknowledged while the check is held, the source
// collects the acknowledged segments and the backup assembles the database
// once the check passes.
func TestTheBackupStagesTheIncrementsWhileTheVerificationBlocks(t *testing.T) {
	r := newRelay(t)
	r.writeSettings(settings{
		SpoolMode:     "FULL",
		SpoolMaxBytes: 2 << 20,
		WALMaxBytes:   1 << 20,
	})
	r.startPrimary()
	r.createSchema()
	r.insert(50)
	r.entries(100)

	started, release := r.slowVerification()
	r.startBackup()
	if !waitFor(catchUpTimeout, started) {
		t.Fatalf("the backup did not start the verification: %+v", r.backupStats())
	}
	if !waitFor(catchUpTimeout, func() bool {
		st := r.backupStats()
		return st.InstallStage == backup.StageVerifying && st.Verifying
	}) {
		t.Fatalf("the backup is not verifying the snapshot: %+v", r.backupStats())
	}
	if _, err := os.Stat(r.backupDBPath()); !os.IsNotExist(err) {
		t.Fatalf("the backup database exists while the snapshot is verified: %v", err)
	}
	if _, err := os.Stat(r.backupDBPath() + ".staging"); err != nil {
		t.Fatalf("the staging log is missing while the snapshot is verified: %v", err)
	}

	// The increments that follow the baseline are staged while the
	// verification is held: the durable frontier advances and the source
	// acknowledges it.
	r.insert(10)
	if !waitFor(catchUpTimeout, func() bool {
		src := r.sourceStats()
		bck := r.backupStats()
		return bck.InstallStage == backup.StageVerifying && bck.Verifying &&
			bck.StagedSeq > 0 && bck.StagingBytes > 0 &&
			bck.StagedSeq == src.CapturedSeq && src.PeerSeq == src.CapturedSeq
	}) {
		t.Fatalf("the backup did not stage the increment while the snapshot is verified: %+v\nsource: %+v",
			r.backupStats(), r.sourceStats())
	}

	// The primary writes for longer than the window of the isolation of a
	// peer that does not make progress: the increments exceed the budget
	// of the spool several times over while the verification is held.
	deadline := time.Now().Add(11 * time.Second)
	var maxSpool int64
	for {
		// The rows carry a large payload: the staging log grows past the
		// budget of the spool without waiting for many rounds of
		// transactions.
		if _, err := r.primary.do("blob 8 %d", 16<<10); err != nil {
			t.Fatalf("the primary did not write: %v", err)
		}
		src := r.sourceStats()
		bck := r.backupStats()
		if src.Spool.Bytes > maxSpool {
			maxSpool = src.Spool.Bytes
		}
		if src.SpoolFull {
			t.Fatalf("the spool is full while the verification is held: %+v", src)
		}
		if src.Protected {
			t.Fatalf("the source protects the primary database while the verification is held: %+v", src)
		}
		if src.Resyncs != 0 {
			t.Fatalf("the source asked for %d resyncs while the verification is held, want none", src.Resyncs)
		}
		if bck.InstallStage != backup.StageVerifying || !bck.Verifying {
			t.Fatalf("the verification ended while it is held: %+v", bck)
		}
		if bck.VerifyError != "" {
			t.Fatalf("the verification failed while it is held: %q", bck.VerifyError)
		}
		if bck.AppliedSeq != 0 || bck.Snapshots != 0 {
			t.Fatalf("the backup installed the snapshot while the verification is held: %+v", bck)
		}
		if _, err := os.Stat(r.backupDBPath()); !os.IsNotExist(err) {
			t.Fatalf("the backup database exists while the snapshot is verified: %v", err)
		}
		if peer, ok := backupPeer(src, peerID); ok {
			if peer.Released || peer.Isolated {
				t.Fatalf("the source let the peer go while it staged the increments: %+v", peer)
			}
			if !peer.Connected {
				t.Fatalf("the peer is not connected while it stages the increments: %+v", peer)
			}
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// The staged increments are durable and acknowledged: the source
	// collected the segments they cover and the spool stayed bounded.
	if !waitFor(catchUpTimeout, func() bool {
		src := r.sourceStats()
		bck := r.backupStats()
		return bck.StagedSeq == src.CapturedSeq && src.PeerSeq == src.CapturedSeq
	}) {
		t.Fatalf("the backup did not stage the increments while the snapshot is verified: %+v\nsource: %+v",
			r.backupStats(), r.sourceStats())
	}
	src := r.sourceStats()
	bck := r.backupStats()
	if bck.StagingBytes <= uint64(src.Spool.MaxBytes) {
		t.Errorf("the staging log holds %d bytes, want more than the %d bytes of the spool",
			bck.StagingBytes, src.Spool.MaxBytes)
	}
	if maxSpool > src.Spool.MaxBytes {
		t.Errorf("the spool grew to %d bytes, the limit is %d bytes", maxSpool, src.Spool.MaxBytes)
	}
	if src.Spool.Bytes > src.Spool.MaxBytes {
		t.Errorf("the spool holds %d bytes, the limit is %d bytes", src.Spool.Bytes, src.Spool.MaxBytes)
	}
	if src.SpoolFull || src.Protected {
		t.Errorf("the source is not healthy while the verification is held: %+v", src)
	}
	if src.Resyncs != 0 {
		t.Errorf("the source asked for %d resyncs while the verification is held, want none", src.Resyncs)
	}
	peer, ok := backupPeer(src, peerID)
	if !ok {
		t.Fatalf("the source does not know the backup peer: %+v", src.Peers)
	}
	if peer.Released || peer.Isolated {
		t.Errorf("the source let the peer go while it staged the increments: %+v", peer)
	}
	if peer.AppliedSeq != bck.StagedSeq {
		t.Errorf("the source acknowledged the sequence number %d, the staging log holds %d", peer.AppliedSeq, bck.StagedSeq)
	}
	if bck.InstallStage != backup.StageVerifying || !bck.Verifying {
		t.Errorf("the backup is not verifying the snapshot: %+v", bck)
	}
	if bck.VerifyError != "" {
		t.Errorf("the verification failed while it is held: %q", bck.VerifyError)
	}
	if bck.AppliedSeq != 0 || bck.Snapshots != 0 {
		t.Errorf("the backup installed the snapshot while the verification is held: %+v", bck)
	}
	if st := r.backupStats(); st.LastError != "" {
		t.Errorf("the backup reports the error %q while it stages the increments", st.LastError)
	}

	// The verification passes: the snapshot is promoted and the staged
	// increments are replayed into the database.
	release()
	r.waitCatchUp()
	if !waitFor(catchUpTimeout, func() bool {
		st := r.backupStats()
		return st.InstallStage == "" && !st.Verifying && st.StagedSeq == 0 && st.StagingBytes == 0 && st.Snapshots == 1
	}) {
		t.Fatalf("the backup did not finish the assembly: %+v", r.backupStats())
	}
	st := r.backupStats()
	if st.VerifyError != "" {
		t.Errorf("the verification error is %q, want none", st.VerifyError)
	}
	if st.ApplyErrors != 0 {
		t.Errorf("the backup failed to apply %d transactions", st.ApplyErrors)
	}
	if got := st.AppliedSeq; got != r.sourceStats().CapturedSeq {
		t.Errorf("the backup applied %d transactions, the source captured %d", got, r.sourceStats().CapturedSeq)
	}
	for _, path := range []string{r.backupDBPath() + ".staging", r.backupDBPath() + ".new", r.backupDBPath() + ".new.resume"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s was not removed after the assembly: %v", path, err)
		}
	}
	if _, err := os.Stat(r.backupDBPath()); err != nil {
		t.Fatalf("the backup database is missing after the assembly: %v", err)
	}
	r.compare()
}

// backupPeer returns the state of a peer at the source.
func backupPeer(src source.Stats, id string) (source.PeerStat, bool) {
	for _, peer := range src.Peers {
		if peer.ID == id {
			return peer, true
		}
	}
	return source.PeerStat{}, false
}

// TestTheColdBackupProgramVerifiesTheSnapshot checks that the cold backup
// program verifies the snapshot before the baseline is installed when the
// flag of the verification is set.
func TestTheColdBackupProgramVerifiesTheSnapshot(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.entries(100)

	r.startBackupProgram(backupPeerID, "-verify")
	r.waitBackupSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
	st := r.backupStatus()
	if st.InstallStage != "" {
		t.Errorf("the install stage of the backup is %q, want none", st.InstallStage)
	}
	if st.Verifying {
		t.Error("the backup is still verifying the snapshot")
	}
	if st.VerifyError != "" {
		t.Errorf("the verification error is %q, want none", st.VerifyError)
	}
	if st.StagedSeq != 0 || st.StagingBytes != 0 {
		t.Errorf("the backup holds the staged sequence number %d and %d bytes, want none", st.StagedSeq, st.StagingBytes)
	}
	r.compare()
}
