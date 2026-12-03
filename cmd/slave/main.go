// Command slave keeps the read-only replica of a primary database in sync
// with the source of a relay.
//
// The replica is a SQLite database in the write-ahead log mode: the relay
// writes the increments of the chain into the log next to it and the business
// reads the replica while the relay writes to it. The replica is allowed to
// lag behind the primary and it does not offer the guarantee that a read
// holds the writes of the process.
//
// Run it with:
//
//	cmd/slave -root /var/lib/relay/replicas -token /etc/relay/token \
//	    -database app.db -stream 1 -peer-id replica-1 -addr 10.0.0.5:9000
//
// The program writes its status into <root>/<database>/status.json and its
// log into the standard error.
//
// The signals of the program:
//
//	SIGTERM, SIGINT  stop the program
//
// The role of the program is the replica. The cold backup is the program
// cmd/backup: the two of them name the deployment with the same flags and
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

	"github.com/cnlangzi/sqlite-relay/internal/cli"
	"github.com/cnlangzi/sqlite-relay/slave"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "slave: %v\n", err)
		os.Exit(1)
	}
}

// run runs the replica until the program is stopped.
func run() error {
	fs := flag.NewFlagSet("slave", flag.ExitOnError)
	var flags cli.Flags
	flags.Bind(fs)
	checkpoint := fs.Int64("checkpoint-bytes", 0, "the size the log of the replica may grow to before it is checkpointed")
	verify := fs.Bool("verify", false, "check the integrity of the replica before a snapshot is installed")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	if err := flags.Check(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	peer, err := slave.Open(ctx, slave.Config{
		Root:               flags.Root,
		Protocol:           flags.Protocol(),
		WALCheckpointBytes: *checkpoint,
		Verify:             *verify,
	})
	if err != nil {
		return err
	}
	go cli.Report(ctx, flags.StatusPath(), "slave", peer.Stats, func(st slave.Stats) string { return st.LastError })

	if err := peer.Run(ctx, flags.Addr); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
