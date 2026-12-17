//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/slave"
)

// TestTheColdBackupProgramHoldsTheDataOfThePrimary checks that the cold
// backup program syncs the primary database and that the business may read
// its database while the backup is paused.
//
// The program is the deployment form of the cold backup: it takes its
// settings from the command line, it writes its status into its file and it
// pauses itself when it is sent a signal.
func TestTheColdBackupProgramHoldsTheDataOfThePrimary(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.entries(100)

	r.startBackupProgram(backupPeerID)
	// The backup takes the baseline of the stream: the transactions that
	// follow it are applied.
	r.waitBackupSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })

	// The status of the program holds the sequence number it applied.
	st := r.backupStatus()
	if st.AppliedSeq == 0 {
		t.Fatalf("the status of the backup program holds no applied sequence number: %+v", st)
	}
	if st.State != "syncing" {
		t.Errorf("the backup program is in the state %q, want %q", st.State, "syncing")
	}
	if st.Mode != "incremental" {
		t.Errorf("the mode of the backup program is %q, want %q", st.Mode, "incremental")
	}

	// The business reads the database of the backup while the backup is
	// paused.
	r.pauseBackupProgram()
	r.compare()

	// The backup continues after the resume.
	r.resumeBackupProgram()
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
}

// TestTheColdBackupProgramTakesFullCopies checks that the cold backup
// program takes full copies of the primary database when it is asked to.
//
// The program asks for the copies with the flag of the full mode: it does
// not consume the increments of the stream and the source captures nothing
// for it.
func TestTheColdBackupProgramTakesFullCopies(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)

	r.startBackupProgram(backupPeerID, "-full")

	// The status of the program holds the mode of the backup.
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.Mode == "full" }) {
		t.Fatalf("the backup program is not in the full mode: %+v", r.backupStatus())
	}
	// The copy of the primary database is installed.
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.Snapshots > 0 }) {
		t.Fatalf("the backup program did not take a copy of the primary database: %+v", r.backupStatus())
	}
	r.compare()

	// The source captures nothing for a peer that takes full copies: it
	// does not capture.
	if st := r.sourceStats(); st.Capturing {
		t.Errorf("the primary side captures for a peer that takes full copies: %+v", st)
	}
}

// TestTheReplicaProgramHoldsTheDataOfThePrimary checks that the replica
// program syncs the primary database and that the business reads the replica
// while the relay writes to it.
func TestTheReplicaProgramHoldsTheDataOfThePrimary(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(200)
	r.entries(100)

	r.startReplicaProgram(replicaPeerID)
	// The replica takes the baseline of the stream: the transactions that
	// follow it are applied.
	r.waitReplicaSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })

	// The status of the program holds the sequence number it applied and
	// the age of its last acknowledgement.
	st := r.replicaStatus()
	if st.AppliedSeq == 0 {
		t.Fatalf("the status of the replica program holds no applied sequence number: %+v", st)
	}
	if st.LastAck.IsZero() {
		t.Fatalf("the status of the replica program holds no acknowledgement: %+v", st)
	}
	if !r.waitReplicaStatus(func(st slave.Stats) bool { return st.Lag > 0 }) {
		t.Errorf("the status of the replica program holds no lag: %+v", r.replicaStatus())
	}

	r.compareReplica()
}

// TestTheReplicaIsReadWhileThePrimaryWrites checks that the business reads
// the replica while the primary writes.
//
// The replica holds the transactions of the stream as a whole: the reader
// never sees half a transaction.
func TestTheReplicaIsReadWhileThePrimaryWrites(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(100)
	r.startReplicaProgram(replicaPeerID)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })

	// The business holds the replica open while the primary writes.
	db := r.openReplicaDB()
	defer func() { _ = db.Close() }()
	counts := make(chan int, 256)
	stop := make(chan struct{})
	go func() {
		defer close(counts)
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM entries").Scan(&n); err != nil {
				return
			}
			select {
			case counts <- n:
			default:
			}
		}
	}()

	// The primary writes transactions of ten rows.
	for range 20 {
		if _, err := r.primary.do("entries 10"); err != nil {
			t.Fatalf("the insert of the entries: %v", err)
		}
	}
	close(stop)

	// The reader saw whole transactions only.
	for n := range counts {
		if n%10 != 0 {
			t.Errorf("the reader saw %d rows of the entries table, want a multiple of 10", n)
		}
	}

	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })
	r.compareReplica()
}

// TestTheReplicaContinuesAfterACrash checks that the replica program
// continues after it died.
//
// The replica persists the sequence number it applied: it continues where it
// stopped and it asks for a new baseline only when the stream of the source
// does not cover it any more.
func TestTheReplicaContinuesAfterACrash(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(100)
	r.startReplicaProgram(replicaPeerID)
	// The replica takes the baseline of the stream: the transactions that
	// follow it are applied.
	r.waitReplicaSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })
	applied := r.replicaStatus().AppliedSeq
	epoch := r.replicaState().Epoch

	// A big transaction: the replica is applying it when it dies.
	r.bulk(2000)
	if !waitFor(catchUpTimeout, func() bool { return r.sourceStats().CapturedSeq > applied }) {
		t.Fatalf("the source did not capture the increments: %+v", r.sourceStats())
	}
	if err := r.replica.crash(); err == nil {
		t.Fatal("the replica was killed, want the error of the wait")
	}

	// The replica comes back and catches up.
	r.startReplicaProgram(replicaPeerID)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })
	if got := r.replicaState().Epoch; got != epoch {
		t.Errorf("the replica is part of the stream of the generation %d, want the generation %d: the stream did not survive the crash",
			got, epoch)
	}
	r.compareReplica()
}

// TestTheBackupAndTheReplicaShareTheStream checks that the cold backup and
// the replica consume the same stream of the source.
//
// The source tells the peers apart: it collects the segments of the stream
// when every peer acknowledged them.
func TestTheBackupAndTheReplicaShareTheStream(t *testing.T) {
	r := newRelay(t)
	r.startPrimary()
	r.createSchema()
	r.insert(100)

	r.startBackupProgram(backupPeerID)
	r.startReplicaProgram(replicaPeerID)
	// The peers take the baseline of the stream: the transactions that follow
	// it are applied.
	r.waitBackupSnapshot()
	r.waitReplicaSnapshot()
	r.insert(10)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })

	// The source knows both peers.
	peers := r.sourceStats().Peers
	if len(peers) != 2 {
		t.Fatalf("the source knows %d peers, want 2: %+v", len(peers), peers)
	}
	for _, peer := range peers {
		if peer.AppliedSeq == 0 {
			t.Errorf("the peer %q applied no transaction: %+v", peer.ID, peer)
		}
	}

	// The replica is away: it stops acknowledging the stream.
	applied := r.replicaStatus().AppliedSeq
	if err := r.replica.crash(); err == nil {
		t.Fatal("the replica was killed, want the error of the wait")
	}
	r.insert(50)
	r.waitProgramCatchUp(func() uint64 { return r.backupStatus().AppliedSeq })

	// The segments that the replica did not apply are still on the disk: the
	// backup acknowledged them, the replica did not.
	bytes, count := r.segmentBytesAfter(applied)
	if count == 0 {
		t.Errorf("the spool holds no segment after the sequence number %d the replica applied", applied)
	}
	if bytes == 0 {
		t.Errorf("the segments after the sequence number %d the replica applied hold no bytes", applied)
	}

	// The replica comes back and catches up: the segments are collected.
	r.startReplicaProgram(replicaPeerID)
	r.waitProgramCatchUp(func() uint64 { return r.replicaStatus().AppliedSeq })
	if !waitFor(catchUpTimeout, func() bool {
		_, count := r.segmentBytesAfter(applied)
		return count == 0
	}) {
		t.Errorf("the spool holds the segments after the sequence number %d the replica applied", applied)
	}
	r.compareReplica()
}
