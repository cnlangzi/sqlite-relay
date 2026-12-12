package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/internal/cli"
)

// runBackup runs the cold backup until the program is stopped.
func runBackup(args []string) error {
	fs := flag.NewFlagSet(backupRole, flag.ExitOnError)
	var flags cli.Flags
	flags.Bind(fs)
	verify := fs.Bool("verify", false, "check the integrity of the backup database before a snapshot is installed")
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
		Protocol: flags.Protocol(),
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
	peer, err := backup.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	go cli.Report(ctx, cli.StatusPath(cfg.Root, cfg.Protocol.DatabaseID), name, peer.Stats, func(st backup.Stats) string { return st.LastError })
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
