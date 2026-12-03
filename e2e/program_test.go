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

// The names of the programs of the relay.
const (
	// backupProgram is the name of the program of the cold backup.
	backupProgram = "backup"
	// slaveProgram is the name of the program of the replica.
	slaveProgram = "slave"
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
// The programs are the deployment form of the roles: the tests start them
// the way a deployment starts them. They are built once and they are removed
// when the tests are over.
func TestMain(m *testing.M) {
	code := m.Run()
	if programDir != "" {
		_ = os.RemoveAll(programDir)
	}
	os.Exit(code)
}

// programDir is the directory the programs of the relay were built into.
var programDir string

// programs holds the paths of the programs of the relay.
type programs struct {
	// backup is the path of the program of the cold backup.
	backup string
	// slave is the path of the program of the replica.
	slave string
}

// buildPrograms builds the programs of the relay.
//
// The programs are built out of the module of the tests: the go command
// finds them in the module it runs in.
func buildPrograms() (programs, error) {
	dir, err := os.MkdirTemp("", "sqlite-relay-e2e-bin-")
	if err != nil {
		return programs{}, fmt.Errorf("create the directory of the programs: %w", err)
	}
	programDir = dir
	backup, err := buildProgram(dir, backupProgram, "github.com/cnlangzi/sqlite-relay/cmd/backup")
	if err != nil {
		return programs{}, err
	}
	slave, err := buildProgram(dir, slaveProgram, "github.com/cnlangzi/sqlite-relay/cmd/slave")
	if err != nil {
		return programs{}, err
	}
	return programs{backup: backup, slave: slave}, nil
}

// buildProgram builds one program of the relay into the directory.
func buildProgram(dir, name, pkg string) (string, error) {
	bin := filepath.Join(dir, name)
	cmd := exec.Command("go", "build", "-o", bin, pkg)
	if b, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build %s: %v: %s", pkg, err, b)
	}
	return bin, nil
}

// builtPrograms builds the programs of the relay once.
var builtPrograms = sync.OnceValues(buildPrograms)

// startBackupProgram starts the cold backup program against the primary.
//
// The program is the deployment form of the cold backup: it reads its
// settings from the command line and it writes its status into its file.
func (r *relay) startBackupProgram(peerID string) *child {
	r.t.Helper()
	if r.remote == "" {
		r.t.Fatal("the backup program needs the address of the primary")
	}
	bin, err := builtPrograms()
	if err != nil {
		r.t.Fatalf("build the programs of the relay: %v", err)
	}
	c := r.spawnProgram(bin.backup,
		"-root", filepath.Join(r.dir, backupRoot),
		"-token", filepath.Join(r.dir, tokenName),
		"-database", databaseID,
		"-stream", strconv.Itoa(streamID),
		"-peer-id", peerID,
		"-addr", r.remote,
	)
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
	bin, err := builtPrograms()
	if err != nil {
		r.t.Fatalf("build the programs of the relay: %v", err)
	}
	c := r.spawnProgram(bin.slave,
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
// chain the replica is part of and the sequence number it applied.
type replicaState struct {
	// Epoch is the generation of the chain the replica is part of.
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
		captured := r.sourceStats().CapturedSeq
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
