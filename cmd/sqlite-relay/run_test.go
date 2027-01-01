package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestTheProgramWithARunWithoutAConfigReportsTheUsage checks that the
// program with the run subcommand and without a configuration file ends with
// the code two and reports the usage.
func TestTheProgramWithARunWithoutAConfigReportsTheUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := dispatch([]string{runCommand}, &stdout, &stderr); code != 2 {
		t.Fatalf("the exit code is %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "usage: sqlite-relay") {
		t.Fatalf("the usage is not in the standard error: %q", stderr.String())
	}
}

// TestTheProgramWithAConfigThatIsNotThereFails checks that the program ends
// with the code one when the configuration file cannot be read.
func TestTheProgramWithAConfigThatIsNotThereFails(t *testing.T) {
	var stdout, stderr bytes.Buffer

	path := filepath.Join(t.TempDir(), "peers.yaml")
	if code := dispatch([]string{runCommand, "-config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("the exit code is %d, want 1", code)
	}
}

// TestTheProgramWithAnInvalidConfigFails checks that the program ends with
// the code one when the configuration file does not hold a valid deployment.
//
// The program opens no peer when the configuration is not valid: the
// directory of the peers does not exist.
func TestTheProgramWithAnInvalidConfigFails(t *testing.T) {
	tests := []struct {
		name string
		// config holds the peers of the configuration file. The placeholder
		// %root% names the directory of the peers.
		config string
		// want holds the parts of the failure the program has to name.
		want []string
	}{
		{
			name: "a key that the program does not know",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
    verifye: true
`,
			want: []string{"verifye"},
		},
		{
			name: "the key of the replica in a cold backup",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
    checkpoint-bytes: 4194304
`,
			want: []string{"checkpoint-bytes"},
		},
		{
			name: "the key of the cold backup in a replica",
			config: `peers:
  - role: slave
    root: %root%/replicas
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: replica-1
    addr: 127.0.0.1:9000
    full: true
`,
			want: []string{"full"},
		},
		{
			name: "the interval of the cold backup in a replica",
			config: `peers:
  - role: slave
    root: %root%/replicas
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: replica-1
    addr: 127.0.0.1:9000
    full-interval: 6h
`,
			want: []string{"full-interval"},
		},
		{
			name: "a role that is not known",
			config: `peers:
  - role: replica
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
`,
			want: []string{"replica"},
		},
		{
			name: "a peer without a token",
			config: `peers:
  - role: backup
    root: %root%/backups
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
`,
			want: []string{"token"},
		},
		{
			name: "a peer without a stream",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    peer-id: backup-1
    addr: 127.0.0.1:9000
`,
			want: []string{"stream"},
		},
		{
			name:   "a file without a peer",
			config: "peers: []\n",
			want:   []string{"peer"},
		},
		{
			name:   "an empty file",
			config: "",
			want:   []string{"empty"},
		},
		{
			name: "a file with two documents",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
---
peers:
  - role: slave
    root: %root%/replicas
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: replica-1
    addr: 127.0.0.1:9001
`,
			want: []string{"document"},
		},
		{
			name: "peers that share a directory",
			config: `peers:
  - role: backup
    root: %root%/peers
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
  - role: slave
    root: %root%/peers
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: replica-1
    addr: 127.0.0.1:9001
`,
			want: []string{"share"},
		},
		{
			name: "an entry with no snapshot lane",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
    snapshot-lanes: 0
`,
			want: []string{"snapshot lanes"},
		},
		{
			name: "an entry with too many snapshot lanes",
			config: `peers:
  - role: slave
    root: %root%/replicas
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: replica-1
    addr: 127.0.0.1:9000
    snapshot-lanes: 65
`,
			want: []string{"snapshot lanes"},
		},
		{
			name: "peers that name the same deployment",
			config: `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
  - role: slave
    root: %root%/replicas
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
`,
			want: []string{"deployment"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeConfig(t, dir, tt.config)
			var stdout, stderr bytes.Buffer

			if code := dispatch([]string{runCommand, "-config", path}, &stdout, &stderr); code != 1 {
				t.Fatalf("the exit code is %d, want 1: %q", code, stderr.String())
			}
			for _, want := range tt.want {
				if !strings.Contains(stderr.String(), want) {
					t.Errorf("the failure does not name %q: %q", want, stderr.String())
				}
			}
			if _, err := os.Stat(filepath.Join(dir, "peers")); !os.IsNotExist(err) {
				t.Errorf("the program created the directory of the peers: %v", err)
			}
		})
	}
}

// writeConfig writes a configuration file into the directory of the test.
//
// The placeholder %root% of the file is replaced by the directory of the
// peers.
func writeConfig(t *testing.T, dir, config string) string {
	t.Helper()
	path := filepath.Join(dir, "peers.yaml")
	body := strings.ReplaceAll(config, "%root%", filepath.Join(dir, "peers"))
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write the configuration file: %v", err)
	}
	return path
}

// TestTheColdBackupOfAConfigFileTakesTheModeOfItsEntry checks that the cold
// backup of a configuration file runs in the mode of its entry.
func TestTheColdBackupOfAConfigFileTakesTheModeOfItsEntry(t *testing.T) {
	tests := []struct {
		name string
		// keys holds the keys of the entry that name the mode.
		keys string
		// mode is the mode the cold backup has to run in.
		mode protocol.Mode
		// interval is the time between two full copies of the database.
		interval time.Duration
	}{
		{
			name: "an entry without the full mode",
			mode: protocol.ModeIncremental,
		},
		{
			name:     "an entry that takes full copies",
			keys:     "    full: true\n",
			mode:     protocol.ModeFull,
			interval: 24 * time.Hour,
		},
		{
			name:     "an entry that takes full copies every six hours",
			keys:     "    full: true\n    full-interval: 6h\n",
			mode:     protocol.ModeFull,
			interval: 6 * time.Hour,
		},
		{
			name: "an entry with an interval and without the full mode",
			keys: "    full-interval: 6h\n",
			mode: protocol.ModeIncremental,
		},
		{
			name:     "an entry that takes full copies with an interval that is not positive",
			keys:     "    full: true\n    full-interval: 0s\n",
			mode:     protocol.ModeFull,
			interval: 24 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeConfig(t, dir, `peers:
  - role: backup
    root: %root%/backups
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: backup-1
    addr: 127.0.0.1:9000
`+tt.keys)

			entries, err := readPeers(path)
			if err != nil {
				t.Fatalf("read the configuration file: %v", err)
			}
			if err := checkPeers(entries); err != nil {
				t.Fatalf("the configuration file is not valid: %v", err)
			}

			cfg := entries[0].backupConfig()
			if cfg.Protocol.Mode != tt.mode {
				t.Errorf("the mode of the cold backup is %s, want %s", cfg.Protocol.Mode, tt.mode)
			}
			if cfg.Protocol.RefreshInterval != tt.interval {
				t.Errorf("the interval of the cold backup is %s, want %s", cfg.Protocol.RefreshInterval, tt.interval)
			}
		})
	}
}

// TestTheSnapshotLanesOfAConfigFile checks that the snapshot lanes of a
// configuration file name the connections of the download of the snapshot.
func TestTheSnapshotLanesOfAConfigFile(t *testing.T) {
	tests := []struct {
		name string
		// keys holds the keys of the entry that name the lanes.
		keys string
		// lanes is the number of the lanes the peer has to take.
		lanes int
	}{
		{name: "an entry without the snapshot lanes", lanes: 8},
		{name: "an entry with four lanes", keys: "    snapshot-lanes: 4\n", lanes: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, role := range []string{backupRole, slaveRole} {
				path := writeConfig(t, dir, fmt.Sprintf(`peers:
  - role: %s
    root: %%root%%/%s
    token: /etc/relay/token
    database: primary.db
    stream: 1
    peer-id: peer-1
    addr: 127.0.0.1:9000
`, role, role)+tt.keys)

				entries, err := readPeers(path)
				if err != nil {
					t.Fatalf("read the configuration file: %v", err)
				}
				if err := checkPeers(entries); err != nil {
					t.Fatalf("the configuration file is not valid: %v", err)
				}
				var got int
				if role == backupRole {
					got = entries[0].backupConfig().Protocol.SnapshotLanes
				} else {
					got = entries[0].slaveConfig().Protocol.SnapshotLanes
				}
				if got != tt.lanes {
					t.Errorf("the %s takes %d snapshot lanes, want %d", role, got, tt.lanes)
				}
			}
		})
	}
}

// TestTheProgramWithAPeerThatCannotBeOpenedFails checks that the program
// ends with the code one when a peer of the configuration cannot be opened.
//
// The peers are opened before they run: a deployment that cannot be opened
// ends the program before a peer of it runs.
func TestTheProgramWithAPeerThatCannotBeOpenedFails(t *testing.T) {
	dir := t.TempDir()
	// The name of the peer holds a slash: the protocol does not accept it.
	path := writeConfig(t, dir, `peers:
  - role: backup
    root: %root%/backups
    token: %root%/token
    database: primary.db
    stream: 1
    peer-id: backups/backup-1
    addr: 127.0.0.1:9000
`)
	var stdout, stderr bytes.Buffer

	if code := dispatch([]string{runCommand, "-config", path}, &stdout, &stderr); code != 1 {
		t.Fatalf("the exit code is %d, want 1: %q", code, stderr.String())
	}
}

// TestTheProgramEndsWhenAPeerFails checks that the program ends with the
// failure of the peer that failed.
//
// The peers that run are cancelled with the peer that failed.
func TestTheProgramEndsWhenAPeerFails(t *testing.T) {
	failed := errors.New("the source is gone")
	stopped := make(chan struct{})
	peers := []*peer{
		{
			entry: peerEntry{PeerID: "backup-1"},
			run:   func(context.Context) error { return failed },
		},
		{
			entry: peerEntry{PeerID: "replica-1"},
			run: func(ctx context.Context) error {
				<-ctx.Done()
				close(stopped)
				return ctx.Err()
			},
		},
	}

	err := runPeers(context.Background(), peers)
	if !errors.Is(err, failed) {
		t.Fatalf("the error is %v, want %v", err, failed)
	}
	<-stopped
}
