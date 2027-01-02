package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/internal/cli"
	"github.com/cnlangzi/sqlite-relay/protocol"
)

// defaultFullInterval is the time between two full copies of the database.
//
// The default belongs to the program: it is the choice of the operator and
// not a constant of the library.
const defaultFullInterval = 24 * time.Hour

// fullMode holds the settings of the full mode of a cold backup.
type fullMode struct {
	// full tells the backup to take full copies of the database.
	full bool
	// interval is the time between two full copies of the database.
	interval time.Duration
}

// bindFullMode binds the settings of the full mode to the flag set.
func bindFullMode(fs *flag.FlagSet) *fullMode {
	m := &fullMode{}
	fs.BoolVar(&m.full, "full", false, "take a full copy of the database instead of the increments of the stream, off by default")
	fs.DurationVar(&m.interval, "full-interval", defaultFullInterval, "the time between two full copies")
	return m
}

// config returns the settings of the connection of a cold backup.
//
// A cold backup that takes the increments of the stream keeps the settings of
// the incremental mode: the source captures for it as usual.
//
// An interval that is not positive is the default of the program: the
// default of the library is the fallback of the packages that use them.
func (m fullMode) config(cfg protocol.Config) protocol.Config {
	if !m.full {
		return cfg
	}
	cfg.Mode = protocol.ModeFull
	cfg.RefreshInterval = m.interval
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = defaultFullInterval
	}
	return cfg
}

// runBackup runs the cold backup until the program is stopped.
func runBackup(args []string) error {
	fs := flag.NewFlagSet(backupRole, flag.ExitOnError)
	var flags cli.Flags
	flags.Bind(fs)
	verify := fs.Bool("verify", false, "check the integrity of the backup database before a snapshot is installed")
	mode := bindFullMode(fs)
	// The flag set ends the program on a flag it cannot parse: the error
	// of the parse never reaches the caller.
	_ = fs.Parse(args)
	if err := flags.Check(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	peer, err := openBackup(ctx, backup.Config{
		Root:     flags.Root,
		Protocol: mode.config(flags.Protocol()),
		Verify:   *verify,
	}, backupRole)
	if err != nil {
		return err
	}
	go control(ctx, []*backupPeer{{name: backupRole, peer: peer}})

	if err := peer.Run(ctx, flags.Addr); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// backupPeer is a cold backup of the program: the peer itself and the name
// its lines of the log carry.
type backupPeer struct {
	// name is the prefix of the lines of the log: it tells the cold
	// backups of a program apart.
	name string
	// peer is the cold backup.
	peer *backup.Peer
}

// openBackup opens the cold backup of a deployment.
//
// The status of the backup is written into the file of the peer and the lines
// of the log carry the name.
func openBackup(ctx context.Context, cfg backup.Config, name string) (*backup.Peer, error) {
	if cfg.Protocol.OnSnapshotProgress == nil {
		cfg.Protocol.OnSnapshotProgress = cli.SnapshotProgressLogger(name)
	}
	peer, err := backup.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	lastStage := ""
	stats := func() backup.Stats {
		st := peer.Stats()
		if st.InstallStage != lastStage {
			lastStage = st.InstallStage
			if st.InstallStage != "" {
				cli.Logf("%s: snapshot install: %s", name, st.InstallStage)
			}
		}
		return st
	}
	go cli.Report(ctx, cli.StatusPath(cfg.Root, cfg.Protocol.DatabaseID), name, stats, func(st backup.Stats) string { return st.LastError })
	return peer, nil
}

// control pauses and resumes the cold backups of the program when the program
// is asked to.
//
// The business reads the database of the backup while the backup is paused.
// The pause survives a restart of the program: the state of the backup holds
// it.
func control(ctx context.Context, backups []*backupPeer) {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(sig)
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-sig:
			for _, b := range backups {
				switch s {
				case syscall.SIGUSR1:
					if err := b.peer.Pause(ctx); err != nil {
						cli.Logf("%s: pause the backup: %v", b.name, err)
						continue
					}
					cli.Logf("%s: the backup is paused", b.name)
				case syscall.SIGUSR2:
					err := b.peer.Resume(ctx)
					if errors.Is(err, backup.ErrSnapshotRequired) {
						cli.Logf("%s: the backup is resumed, it needs a new baseline", b.name)
						continue
					}
					if err != nil {
						cli.Logf("%s: resume the backup: %v", b.name, err)
						continue
					}
					cli.Logf("%s: the backup is resumed", b.name)
				}
			}
		}
	}
}
