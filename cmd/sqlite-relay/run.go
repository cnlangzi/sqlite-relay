package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/internal/cli"
	"github.com/cnlangzi/sqlite-relay/slave"
	"gopkg.in/yaml.v3"
)

// runCommand is the name of the subcommand that runs the peers of a
// configuration file.
const runCommand = "run"

// errUsage reports that the arguments of the program do not name a
// deployment: the program reports its usage and ends with the code two.
var errUsage = errors.New("the arguments do not name a deployment")

// runRun runs the peers of a configuration file until the program is stopped.
//
// The file holds a list of peers: every peer names its role and the
// deployment it belongs to. The program runs every peer of the list in a
// goroutine of its own.
func runRun(args []string) error {
	fs := flag.NewFlagSet(runCommand, flag.ExitOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: sqlite-relay run -config <path>")
	}
	path := fs.String("config", "", "the path of the file that holds the peers of the program")
	// The flag set ends the program on a flag it cannot parse: the error
	// of the parse never reaches the caller.
	_ = fs.Parse(args)
	if *path == "" {
		return errUsage
	}

	entries, err := readPeers(*path)
	if err != nil {
		return err
	}
	if err := checkPeers(entries); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	peers, err := openPeers(ctx, entries)
	if err != nil {
		return err
	}
	return runPeers(ctx, peers)
}

// peersFile is the content of a configuration file.
type peersFile struct {
	// Peers holds the peers of the program.
	Peers []peerEntry `yaml:"peers"`
}

// peerEntry is one peer of a configuration file.
//
// The keys of an entry are the flags of the roles of the relay without their
// leading dash: the entry names the same deployment as the flags do.
type peerEntry struct {
	// Role is the role of the peer: the cold backup or the replica.
	Role string `yaml:"role"`
	// Root is the directory of the peer.
	Root string `yaml:"root"`
	// Token is the path of the file that holds the shared token.
	Token string `yaml:"token"`
	// Database is the name of the database of the deployment.
	Database string `yaml:"database"`
	// Stream is the number of the stream of the deployment.
	Stream *uint64 `yaml:"stream"`
	// PeerID is the name of the peer.
	PeerID string `yaml:"peer-id"`
	// Addr is the address of the source of the deployment.
	Addr string `yaml:"addr"`
	// Verify checks the integrity of the database of the peer before a
	// snapshot is installed.
	Verify bool `yaml:"verify"`
	// Full tells the cold backup to take full copies of the database
	// instead of the increments of the stream. It belongs to the cold
	// backup alone.
	Full bool `yaml:"full"`
	// FullInterval is the time between two full copies of the database. It
	// belongs to the cold backup alone.
	FullInterval *time.Duration `yaml:"full-interval"`
	// CheckpointBytes is the size the log of the replica may grow to. It
	// belongs to the replica alone.
	CheckpointBytes *int64 `yaml:"checkpoint-bytes"`
	// SnapshotLanes is the number of the connections used to download a
	// snapshot.
	SnapshotLanes *int `yaml:"snapshot-lanes"`
}

// readPeers reads the peers of a configuration file.
//
// A key that the program does not know ends the program: a key that is
// spelled wrong would fall back to a default and the peer would not reach the
// source.
func readPeers(path string) ([]peerEntry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var file peersFile
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&file); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("the configuration file is empty")
		}
		return nil, err
	}
	// The file holds one list of peers. A second document would hold peers
	// that never run.
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return nil, errors.New("the configuration file holds more than one document")
	} else if !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(file.Peers) == 0 {
		return nil, errors.New("the configuration file holds no peer")
	}
	return file.Peers, nil
}

// checkPeers checks the peers of a configuration.
//
// The check is fail fast: it ends the program before a peer is opened, so
// that an invalid configuration leaves no directory behind.
func checkPeers(entries []peerEntry) error {
	dirs := map[string]int{}
	deployments := map[deployment]int{}
	for i, e := range entries {
		if err := checkPeer(e); err != nil {
			return fmt.Errorf("%s: %w", e.name(i), err)
		}
		dir := filepath.Join(e.Root, e.Database)
		if j, ok := dirs[dir]; ok {
			return fmt.Errorf("%s and %s share the directory %s", entries[j].name(j), e.name(i), dir)
		}
		dirs[dir] = i
		dep := deployment{addr: e.Addr, database: e.Database, stream: e.stream(), peerID: e.PeerID}
		if j, ok := deployments[dep]; ok {
			return fmt.Errorf("%s and %s name the same deployment", entries[j].name(j), e.name(i))
		}
		deployments[dep] = i
	}
	return nil
}

// checkPeer checks the settings of one peer of a configuration.
func checkPeer(e peerEntry) error {
	if e.Role != backupRole && e.Role != slaveRole {
		return fmt.Errorf("the role %q is neither %q nor %q", e.Role, backupRole, slaveRole)
	}
	if err := e.flags().Check(); err != nil {
		return err
	}
	if e.Stream == nil {
		return errors.New("the number of the stream is missing")
	}
	if e.Role == backupRole && e.CheckpointBytes != nil {
		return errors.New("the key checkpoint-bytes belongs to the replica alone")
	}
	if e.Role == slaveRole && e.Full {
		return errors.New("the key full belongs to the cold backup alone")
	}
	if e.Role == slaveRole && e.FullInterval != nil {
		return errors.New("the key full-interval belongs to the cold backup alone")
	}
	return nil
}

// deployment names the deployment of a peer: the source, the stream and the
// name of the peer.
type deployment struct {
	addr     string
	database string
	stream   uint64
	peerID   string
}

// name returns the name of the peer of a configuration.
//
// The name tells the peers of a configuration apart. A peer that has no name
// yet is named by its position.
func (e peerEntry) name(index int) string {
	if e.PeerID == "" {
		return fmt.Sprintf("the peer %d", index+1)
	}
	return fmt.Sprintf("the peer %q", e.PeerID)
}

// flags returns the settings of the deployment of the peer.
//
// The settings of the configuration file and the flags of the roles of the
// relay name the same deployment.
func (e peerEntry) flags() cli.Flags {
	lanes := cli.DefaultSnapshotLanes
	if e.SnapshotLanes != nil {
		lanes = *e.SnapshotLanes
	}
	return cli.Flags{
		Root:          e.Root,
		Token:         e.Token,
		Database:      e.Database,
		Stream:        e.stream(),
		PeerID:        e.PeerID,
		Addr:          e.Addr,
		SnapshotLanes: lanes,
	}
}

// backupConfig returns the settings of the cold backup of the peer.
func (e peerEntry) backupConfig() backup.Config {
	mode := fullMode{full: e.Full, interval: e.fullInterval()}
	return backup.Config{
		Root:     e.Root,
		Protocol: mode.config(e.flags().Protocol()),
		Verify:   e.Verify,
	}
}

// fullInterval returns the time between two full copies of the database.
//
// The entry of the configuration file may not hold an interval: the default
// one is used then.
func (e peerEntry) fullInterval() time.Duration {
	if e.FullInterval == nil {
		return 0
	}
	return *e.FullInterval
}

// slaveConfig returns the settings of the replica of the peer.
func (e peerEntry) slaveConfig() slave.Config {
	return slave.Config{
		Root:               e.Root,
		Protocol:           e.flags().Protocol(),
		WALCheckpointBytes: e.checkpointBytes(),
		Verify:             e.Verify,
	}
}

// stream returns the number of the stream of the deployment.
func (e peerEntry) stream() uint64 {
	if e.Stream == nil {
		return 0
	}
	return *e.Stream
}

// checkpointBytes returns the size the log of the replica may grow to.
func (e peerEntry) checkpointBytes() int64 {
	if e.CheckpointBytes == nil {
		return 0
	}
	return *e.CheckpointBytes
}

// peer is a peer of a configuration file that the program runs.
type peer struct {
	// entry holds the settings of the peer.
	entry peerEntry
	// backup is the cold backup of the peer. It is nil for a replica.
	backup *backupPeer
	// run runs the peer until the context is done.
	run func(ctx context.Context) error
}

// runPeers runs the peers of a configuration in one process.
//
// Every peer runs in a goroutine of its own. The program ends when the
// context is done. A peer that fails ends the program: the peers that run
// are cancelled with it.
func runPeers(ctx context.Context, peers []*peer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The cold backups of the program are paused and resumed together.
	go control(ctx, backups(peers))

	errs := make(chan error, len(peers))
	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := p.run(ctx)
			if err == nil || errors.Is(err, context.Canceled) {
				return
			}
			errs <- fmt.Errorf("the peer %q: %w", p.entry.PeerID, err)
			cancel()
		}()
	}
	wg.Wait()
	close(errs)

	var first error
	for err := range errs {
		if first == nil {
			first = err
		}
	}
	return first
}

// openPeers opens the peers of a configuration.
//
// The peers are opened before they run: a deployment that cannot be opened
// ends the program before a peer of it runs.
func openPeers(ctx context.Context, entries []peerEntry) ([]*peer, error) {
	peers := make([]*peer, 0, len(entries))
	for _, entry := range entries {
		p := &peer{entry: entry}
		switch entry.Role {
		case backupRole:
			bp, err := openBackup(ctx, entry.backupConfig(), entry.PeerID)
			if err != nil {
				return nil, fmt.Errorf("the peer %q: %w", entry.PeerID, err)
			}
			p.backup = &backupPeer{name: entry.PeerID, peer: bp}
			p.run = func(ctx context.Context) error { return bp.Run(ctx, entry.Addr) }
		case slaveRole:
			sp, err := openSlave(ctx, entry.slaveConfig(), entry.PeerID)
			if err != nil {
				return nil, fmt.Errorf("the peer %q: %w", entry.PeerID, err)
			}
			p.run = func(ctx context.Context) error { return sp.Run(ctx, entry.Addr) }
		default:
			return nil, fmt.Errorf("the peer %q: the role %q is not known", entry.PeerID, entry.Role)
		}
		peers = append(peers, p)
	}
	return peers, nil
}

// backups returns the cold backups of the peers.
func backups(peers []*peer) []*backupPeer {
	var list []*backupPeer
	for _, p := range peers {
		if p.backup != nil {
			list = append(list, p.backup)
		}
	}
	return list
}
