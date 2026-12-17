//go:build e2e

package e2e

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/slave"
)

// The names of the roles of the relay. They are the subcommands of the
// program of the relay.
const (
	// backupProgram is the subcommand of the cold backup.
	backupProgram = "backup"
	// slaveProgram is the subcommand of the replica.
	slaveProgram = "slave"
	// runProgram is the subcommand that runs the peers of a configuration
	// file.
	runProgram = "run"
)

// The directories of the programs of the relay in the work directory.
const (
	// backupRoot is the directory of the cold backup program.
	backupRoot = "backups"
	// replicaRoot is the directory of the replica program.
	replicaRoot = "replicas"
	// statusName is the name of the file that holds the status of a
	// program.
	statusName = "status.json"
)

// The names of the peers of the programs of the relay.
const (
	// backupPeerID is the name of the peer of the cold backup program.
	backupPeerID = "backup-1"
	// replicaPeerID is the name of the peer of the replica program.
	replicaPeerID = "replica-1"
)

// TestMain builds the programs of the relay and runs the tests.
//
// The program is the deployment form of the roles: the tests start it the
// way a deployment starts it, with the subcommand of the role as the first
// argument. It is built once and it is removed when the tests are over.
func TestMain(m *testing.M) {
	code := m.Run()
	if programDir != "" {
		_ = os.RemoveAll(programDir)
	}
	os.Exit(code)
}

// programDir is the directory the programs of the relay were built into.
var programDir string

// buildProgram builds the program of the relay.
//
// The program is built out of the module of the tests: the go command finds
// it in the module it runs in.
func buildProgram() (string, error) {
	dir, err := os.MkdirTemp("", "sqlite-relay-e2e-bin-")
	if err != nil {
		return "", fmt.Errorf("create the directory of the program: %w", err)
	}
	programDir = dir
	bin := filepath.Join(dir, "sqlite-relay")
	cmd := exec.Command("go", "build", "-o", bin, "github.com/cnlangzi/sqlite-relay/cmd/sqlite-relay")
	if b, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build the program: %v: %s", err, b)
	}
	return bin, nil
}

// builtProgram builds the program of the relay once.
var builtProgram = sync.OnceValues(buildProgram)

// startBackupProgram starts the cold backup program against the primary.
//
// The program is the deployment form of the cold backup: it reads its
// settings from the command line and it writes its status into its file.
// The flags of the role are appended to the ones of the deployment.
func (r *relay) startBackupProgram(peerID string, flags ...string) *child {
	r.t.Helper()
	if r.remote == "" {
		r.t.Fatal("the backup program needs the address of the primary")
	}
	bin, err := builtProgram()
	if err != nil {
		r.t.Fatalf("build the program of the relay: %v", err)
	}
	args := []string{
		backupProgram,
		"-root", filepath.Join(r.dir, backupRoot),
		"-token", filepath.Join(r.dir, tokenName),
		"-database", databaseID,
		"-stream", strconv.Itoa(streamID),
		"-peer-id", peerID,
		"-addr", r.remote,
	}
	c := r.spawnProgram(bin, append(args, flags...)...)
	r.coldBackup = c
	return c
}

// startReplicaProgram starts the replica program against the primary.
//
// The program is the deployment form of the replica: it reads its settings
// from the command line and it writes its status into its file.
func (r *relay) startReplicaProgram(peerID string) *child {
	r.t.Helper()
	if r.remote == "" {
		r.t.Fatal("the replica program needs the address of the primary")
	}
	bin, err := builtProgram()
	if err != nil {
		r.t.Fatalf("build the program of the relay: %v", err)
	}
	c := r.spawnProgram(bin, slaveProgram,
		"-root", filepath.Join(r.dir, replicaRoot),
		"-token", filepath.Join(r.dir, tokenName),
		"-database", databaseID,
		"-stream", strconv.Itoa(streamID),
		"-peer-id", peerID,
		"-addr", r.remote,
	)
	r.replica = c
	return c
}

// startRunProgram starts the program of the relay with a configuration file
// that holds a cold backup and a replica.
//
// The program runs both peers in one process: the file names the role and
// the deployment of every peer.
func (r *relay) startRunProgram() *child {
	r.t.Helper()
	if r.remote == "" {
		r.t.Fatal("the program needs the address of the primary")
	}
	bin, err := builtProgram()
	if err != nil {
		r.t.Fatalf("build the program of the relay: %v", err)
	}
	path := r.writeRunConfig()
	c := r.spawnProgram(bin, runProgram, "-config", path)
	r.run = c
	return c
}

// writeRunConfig writes the configuration file of the program.
//
// The file holds a cold backup and a replica: they share the source and they
// have a peer name of their own.
func (r *relay) writeRunConfig() string {
	r.t.Helper()
	path := filepath.Join(r.dir, "peers.yaml")
	var b strings.Builder
	b.WriteString("peers:\n")
	for _, p := range []struct {
		role   string
		root   string
		peerID string
		// checkpoint is the size the log of the replica may grow to. It is
		// zero for a peer that has no log.
		checkpoint int64
	}{
		{role: backupProgram, root: filepath.Join(r.dir, backupRoot), peerID: backupPeerID},
		{role: slaveProgram, root: filepath.Join(r.dir, replicaRoot), peerID: replicaPeerID, checkpoint: 4 << 20},
	} {
		fmt.Fprintf(&b, "  - role: %s\n", p.role)
		fmt.Fprintf(&b, "    root: %q\n", p.root)
		fmt.Fprintf(&b, "    token: %q\n", filepath.Join(r.dir, tokenName))
		fmt.Fprintf(&b, "    database: %s\n", databaseID)
		fmt.Fprintf(&b, "    stream: %d\n", streamID)
		fmt.Fprintf(&b, "    peer-id: %s\n", p.peerID)
		fmt.Fprintf(&b, "    addr: %q\n", r.remote)
		if p.checkpoint > 0 {
			fmt.Fprintf(&b, "    checkpoint-bytes: %d\n", p.checkpoint)
		}
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		r.t.Fatalf("write the configuration file: %v", err)
	}
	return path
}

// spawnProgram starts a program of the relay.
//
// The program is a real process: it reads its settings from the command
// line and it writes its log to the standard error.
func (r *relay) spawnProgram(bin string, args ...string) *child {
	r.t.Helper()
	cmd := exec.Command(bin, args...)
	c := &child{t: r.t, cmd: cmd, out: make(chan string, 16), exited: make(chan struct{})}
	cmd.Stderr = &c.stderr
	if err := cmd.Start(); err != nil {
		r.t.Fatalf("start %s: %v", bin, err)
	}
	go c.wait()
	return c
}

// backupStatusPath returns the path of the status file of the cold backup
// program.
func (r *relay) backupStatusPath() string {
	return filepath.Join(r.dir, backupRoot, databaseID, statusName)
}

// replicaStatusPath returns the path of the status file of the replica
// program.
func (r *relay) replicaStatusPath() string {
	return filepath.Join(r.dir, replicaRoot, databaseID, statusName)
}

// backupStatus returns the status of the cold backup program.
//
// The status of a program that did not write its status yet is empty.
func (r *relay) backupStatus() backup.Stats {
	var st backup.Stats
	_ = readStatus(r.backupStatusPath(), &st)
	return st
}

// replicaStatus returns the status of the replica program.
//
// The status of a program that did not write its status yet is empty.
func (r *relay) replicaStatus() slave.Stats {
	var st slave.Stats
	_ = readStatus(r.replicaStatusPath(), &st)
	return st
}

// readStatus reads the status of a program into the value.
//
// It reports whether the status could be read: a program that did not write
// its status yet has none.
func readStatus(path string, out any) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return json.Unmarshal(b, out) == nil
}

// replicaState is the state of the replica program.
//
// The state file is the memory of the replica: it names the generation of the
// stream the replica is part of and the sequence number it applied.
type replicaState struct {
	// Epoch is the generation of the stream the replica is part of.
	Epoch uint64 `json:"epoch"`
	// AppliedSeq is the sequence number the replica applied and persisted.
	AppliedSeq uint64 `json:"appliedSeq"`
}

// replicaState returns the state of the replica.
func (r *relay) replicaState() replicaState {
	r.t.Helper()
	var st replicaState
	path := filepath.Join(r.dir, replicaRoot, databaseID, "state.json")
	b, err := os.ReadFile(path)
	if err != nil {
		r.t.Fatalf("read the state of the replica: %v", err)
	}
	if err := json.Unmarshal(b, &st); err != nil {
		r.t.Fatalf("decode the state of the replica: %v", err)
	}
	return st
}

// waitBackupStatus waits until the status of the cold backup program holds.
//
// The status of a program is written every second: a program that did not
// write it yet has none.
func (r *relay) waitBackupStatus(cond func(backup.Stats) bool) bool {
	var st backup.Stats
	return waitFor(catchUpTimeout, func() bool {
		if !readStatus(r.backupStatusPath(), &st) {
			return false
		}
		return cond(st)
	})
}

// waitReplicaStatus waits until the status of the replica program holds.
func (r *relay) waitReplicaStatus(cond func(slave.Stats) bool) bool {
	var st slave.Stats
	return waitFor(catchUpTimeout, func() bool {
		if !readStatus(r.replicaStatusPath(), &st) {
			return false
		}
		return cond(st)
	})
}

// waitProgramCatchUp waits until the peer of a program holds the increments
// of the primary.
//
// The condition has to hold for a moment: the capture of the source runs
// after the commit of the business and a sample may be taken before the last
// transaction reached the spool.
func (r *relay) waitProgramCatchUp(applied func() uint64) {
	r.t.Helper()
	since := time.Time{}
	seq := uint64(0)
	if !waitFor(catchUpTimeout, func() bool {
		src := r.sourceStats()
		if !src.Capturing {
			// The source waits for the backup: the capture did not start.
			return false
		}
		captured := src.CapturedSeq
		got := applied()
		if got != captured {
			since = time.Time{}
			return false
		}
		if captured != seq {
			seq = captured
			since = time.Time{}
			return false
		}
		if since.IsZero() {
			since = time.Now()
			return false
		}
		return time.Since(since) > 50*time.Millisecond
	}) {
		r.t.Fatalf("the peer did not catch up: the source captured %d, the peer applied %d",
			r.sourceStats().CapturedSeq, applied())
	}
}

// waitBackupSnapshot waits until the cold backup took the baseline of the
// stream.
//
// The transactions that are committed before the baseline are covered by it:
// they are not part of the stream.
func (r *relay) waitBackupSnapshot() {
	r.t.Helper()
	if !waitFor(catchUpTimeout, func() bool { return r.backupStatus().Snapshots > 0 }) {
		r.t.Fatalf("the cold backup did not take the baseline: %+v", r.backupStatus())
	}
}

// waitReplicaSnapshot waits until the replica took the baseline of the stream.
//
// The transactions that are committed before the baseline are covered by it:
// they are not part of the stream.
func (r *relay) waitReplicaSnapshot() {
	r.t.Helper()
	if !waitFor(catchUpTimeout, func() bool { return r.replicaStatus().Snapshots > 0 }) {
		r.t.Fatalf("the replica did not take the baseline: %+v", r.replicaStatus())
	}
}

// pauseBackupProgram pauses the cold backup program.
//
// The program pauses itself when it is asked to: the business may read the
// database of the backup while the backup is paused.
func (r *relay) pauseBackupProgram() {
	r.t.Helper()
	if err := r.coldBackup.signal(syscall.SIGUSR1); err != nil {
		r.t.Fatalf("pause the backup program: %v", err)
	}
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.State == "paused" }) {
		r.t.Fatalf("the backup program did not pause: %+v", r.backupStatus())
	}
}

// resumeBackupProgram resumes the cold backup program.
func (r *relay) resumeBackupProgram() {
	r.t.Helper()
	if err := r.coldBackup.signal(syscall.SIGUSR2); err != nil {
		r.t.Fatalf("resume the backup program: %v", err)
	}
	if !r.waitBackupStatus(func(st backup.Stats) bool { return st.State == "syncing" }) {
		r.t.Fatalf("the backup program did not resume: %+v", r.backupStatus())
	}
}

// replicaDBPath returns the path of the database of the replica.
func (r *relay) replicaDBPath() string {
	return filepath.Join(r.dir, replicaRoot, databaseID, "replica.db")
}

// openReplicaDB opens the database of the replica for the business.
//
// The business reads the replica while the relay writes to it: the
// connection is read-only.
func (r *relay) openReplicaDB() *sql.DB {
	r.t.Helper()
	db, err := sql.Open("sqlite3", "file:"+r.replicaDBPath()+"?mode=ro&_busy_timeout=5000")
	if err != nil {
		r.t.Fatalf("open the database of the replica: %v", err)
	}
	db.SetMaxOpenConns(1)
	return db
}

// queryReplica runs a query on the database of the replica.
func (r *relay) queryReplica(query string) rows {
	r.t.Helper()
	db := r.openReplicaDB()
	defer func() { _ = db.Close() }()
	res, err := readRows(db, query)
	if err != nil {
		r.t.Fatalf("the query %q on the replica: %v", query, err)
	}
	return res
}

// compareReplica checks that the replica holds the data and the schema of
// the primary database.
func (r *relay) compareReplica() {
	r.t.Helper()
	for _, query := range []string{queryAccounts, queryEntries, querySchema} {
		want := r.queryPrimary(query)
		got := r.queryReplica(query)
		if !reflect.DeepEqual(want, got) {
			r.t.Errorf("the replica does not hold the rows of the primary database for the query %q:\nprimary: %v\nreplica: %v\nstate:%s",
				query, want.Rows, got.Rows, r.programState())
		}
	}
}

// programState returns the statistics of the programs of the relay.
//
// The state is best effort: a program that is gone has no statistics.
func (r *relay) programState() string {
	var b strings.Builder
	b.WriteString("\n  source: ")
	if out, err := r.primary.do("stats"); err == nil {
		b.WriteString(out)
	} else {
		b.WriteString(err.Error())
	}
	b.WriteString("\n  backup: ")
	if out, err := json.Marshal(r.backupStatus()); err == nil {
		b.Write(out)
	}
	b.WriteString("\n  replica: ")
	if out, err := json.Marshal(r.replicaStatus()); err == nil {
		b.Write(out)
	}
	return b.String()
}
