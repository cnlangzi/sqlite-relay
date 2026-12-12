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

	peer, err := backup.Open(ctx, backup.Config{
		Root:     flags.Root,
		Protocol: flags.Protocol(),
		Verify:   *verify,
	})
	if err != nil {
		return err
	}
	go cli.Report(ctx, flags.StatusPath(), backupRole, peer.Stats, func(st backup.Stats) string { return st.LastError })
	go control(ctx, peer)

	if err := peer.Run(ctx, flags.Addr); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// control pauses and resumes the backup when the program is asked to.
//
// The business reads the database of the backup while the backup is paused.
// The pause survives a restart of the program: the state of the backup holds
// it.
func control(ctx context.Context, peer *backup.Peer) {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(sig)
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-sig:
			switch s {
			case syscall.SIGUSR1:
				if err := peer.Pause(ctx); err != nil {
					cli.Logf("%s: pause the backup: %v", backupRole, err)
					continue
				}
				cli.Logf("%s: the backup is paused", backupRole)
			case syscall.SIGUSR2:
				err := peer.Resume(ctx)
				if errors.Is(err, backup.ErrSnapshotRequired) {
					cli.Logf("%s: the backup is resumed, it needs a new baseline", backupRole)
					continue
				}
				if err != nil {
					cli.Logf("%s: resume the backup: %v", backupRole, err)
					continue
				}
				cli.Logf("%s: the backup is resumed", backupRole)
			}
		}
	}
}
