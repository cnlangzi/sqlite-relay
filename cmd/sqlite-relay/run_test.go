package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
