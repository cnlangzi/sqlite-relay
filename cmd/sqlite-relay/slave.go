package main

import (
	"context"
	"errors"
	"flag"
	"os/signal"
	"syscall"

	"github.com/cnlangzi/sqlite-relay/internal/cli"
	"github.com/cnlangzi/sqlite-relay/slave"
)

// runSlave runs the replica until the program is stopped.
func runSlave(args []string) error {
	// The replica has no pause and no resume. The signals of the backup
	// would end it, and every role of the binary runs under the same name:
	// a signal sent by that name reaches all of them.
	signal.Ignore(syscall.SIGUSR1, syscall.SIGUSR2)

	fs := flag.NewFlagSet(slaveRole, flag.ExitOnError)
	var flags cli.Flags
	flags.Bind(fs)
	checkpoint := fs.Int64("checkpoint-bytes", 0, "the size the log of the replica may grow to before it is checkpointed, 4 MB by default")
	verify := fs.Bool("verify", false, "check the integrity of the replica before a snapshot is installed")
	// The flag set ends the program on a flag it cannot parse: the error
	// of the parse never reaches the caller.
	_ = fs.Parse(args)
	if err := flags.Check(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	peer, err := openSlave(ctx, slave.Config{
		Root:               flags.Root,
		Protocol:           flags.Protocol(),
		WALCheckpointBytes: *checkpoint,
		Verify:             *verify,
	}, slaveRole)
	if err != nil {
		return err
	}

	if err := peer.Run(ctx, flags.Addr); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// openSlave opens the replica of a deployment.
//
// The status of the replica is written into the file of the peer and the
// lines of the log carry the name.
func openSlave(ctx context.Context, cfg slave.Config, name string) (*slave.Peer, error) {
	if cfg.Protocol.OnSnapshotProgress == nil {
		cfg.Protocol.OnSnapshotProgress = cli.SnapshotProgressLogger(name)
	}
	peer, err := slave.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	go cli.Report(ctx, cli.StatusPath(cfg.Root, cfg.Protocol.DatabaseID), name, peer.Stats, func(st slave.Stats) string { return st.LastError })
	return peer, nil
}
