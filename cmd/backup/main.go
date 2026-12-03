// Command backup keeps the cold backup of a primary database in sync with the
// source of a relay.
//
// The cold backup owns the file of its database: the relay writes the pages
// of the increments of the chain into it and it leaves no write-ahead log
// behind. The business reads the file while the backup is paused.
//
// Run it with:
//
//	cmd/backup -root /var/lib/relay/backups -token /etc/relay/token \
//	    -database app.db -stream 1 -peer-id backup-1 -addr 10.0.0.5:9000
//
// The program writes its status into <root>/<database>/status.json and its
// log into the standard error.
//
// The signals of the program:
//
//	SIGUSR1        pause the backup: the business may read the backup database
//	SIGUSR2        resume the backup
//	SIGTERM, SIGINT  stop the program
//
// The role of the program is the cold backup. The replica is the program
// cmd/slave: the two of them name the deployment with the same flags and
// the replica has one more for the log it checkpoints.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/cnlangzi/sqlite-relay/backup"
	"github.com/cnlangzi/sqlite-relay/internal/cli"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "backup: %v\n", err)
		os.Exit(1)
	}
}

// run runs the cold backup until the program is stopped.
func run() error {
	fs := flag.NewFlagSet("backup", flag.ExitOnError)
	var flags cli.Flags
	flags.Bind(fs)
	verify := fs.Bool("verify", false, "check the integrity of the backup database before a snapshot is installed")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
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
	go cli.Report(ctx, flags.StatusPath(), "backup", peer.Stats, func(st backup.Stats) string { return st.LastError })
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
					cli.Logf("backup: pause the backup: %v", err)
					continue
				}
				cli.Logf("backup: the backup is paused")
			case syscall.SIGUSR2:
				err := peer.Resume(ctx)
				if errors.Is(err, backup.ErrSnapshotRequired) {
					cli.Logf("backup: the backup is resumed, it needs a new baseline")
					continue
				}
				if err != nil {
					cli.Logf("backup: resume the backup: %v", err)
					continue
				}
				cli.Logf("backup: the backup is resumed")
			}
		}
	}
}
