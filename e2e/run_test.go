//go:build e2e

package e2e

import (
	"syscall"
	"testing"

	"github.com/cnlangzi/sqlite-relay/backup"
)

// TestTheRunProgramRunsThePeersOfAConfigFile checks that the program runs
// the peers of a configuration file in one process.
//
// The file holds a cold backup and a replica: every peer holds a directory of
// its own and writes a status of its own. The signals of the program pause
// the cold backup and leave the replica alone.
func TestTheRunProgramRunsThePeersOfAConfigFile(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)

	r.startRunProgram()
	// The peers take the baseline of the stream: the transactions that follow
	// it are applied.
	r.waitBackupSnapshot()
	r.waitReplicaSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })

	// Both peers of the file caught up with the primary.
	if st := r.backupStatus(); st.State != "syncing" {
		t.Errorf("the cold backup is in the state %q, want %q", st.State, "syncing")
	}
	if st := r.replicaStatus(); st.LastAck.IsZero() {
		t.Errorf("the status of the replica holds no acknowledgement: %+v", st)
	}

	// The signal pauses the cold backup of the file.
	if err := r.run.signal(syscall.SIGUSR1); err != nil {
		t.Fatalf("pause the backups of the program: %v", err)
	}
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.State == "paused" }) {
		t.Fatalf("the cold backup did not pause: %+v", r.backupStatus())
	}

	// The replica keeps applying the increments of the primary: it does not
	// answer the signal of the backup.
	r.insert(50)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })

	// The signal resumes the cold backup.
	if err := r.run.signal(syscall.SIGUSR2); err != nil {
		t.Fatalf("resume the backups of the program: %v", err)
	}
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.State == "syncing" }) {
		t.Fatalf("the cold backup did not resume: %+v", r.backupStatus())
	}
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })

	// The program stops with the code zero.
	if err := r.run.stop(); err != nil {
		t.Fatalf("stop the program: %v: %s", err, r.run.output())
	}
	if code := r.run.exitCode(); code != 0 {
		t.Errorf("the program ended with the code %d, want 0", code)
	}
}
