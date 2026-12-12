// Command sqlite-relay runs the roles of a relay.
//
// The program has one subcommand per role: the cold backup and the replica.
// The two of them name the deployment with the same flags and they differ in
// the role they play.
//
// Run the cold backup with:
//
//	sqlite-relay backup -root /var/lib/relay/backups -token /etc/relay/token \
//	    -database app.db -stream 1 -peer-id backup-1 -addr 10.0.0.5:9000
//
// Run the replica with:
//
//	sqlite-relay slave -root /var/lib/relay/replicas -token /etc/relay/token \
//	    -database app.db -stream 1 -peer-id replica-1 -addr 10.0.0.5:9000
//
// Run a deployment of several peers with a configuration file: every peer of
// the file names its role and its deployment.
//
//	sqlite-relay run -config /etc/relay/peers.yaml
//
// Report the build of the program with:
//
//	sqlite-relay version
//
// The program writes the status of its role into <root>/<database>/status.json
// and its log into the standard error.
//
// The signals of the program:
//
//	SIGUSR1        pause the backup: the business may read the backup database
//	SIGUSR2        resume the backup
//	SIGTERM, SIGINT  stop the program
//
// The cold backup answers the two signals, the replica ignores them. A
// program that runs the peers of a configuration file pauses every cold
// backup of the file and leaves the replicas alone.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// The names of the roles of the relay. They are the names of the subcommands
// of the program and the names of the status reports of the roles.
const (
	// backupRole is the name of the cold backup.
	backupRole = "backup"
	// slaveRole is the name of the replica.
	slaveRole = "slave"
)

func main() {
	os.Exit(dispatch(os.Args[1:], os.Stdout, os.Stderr))
}

// dispatch runs the subcommand the arguments name.
//
// It returns the exit code of the program: the code zero when the
// subcommand ended, the code two when the arguments name no subcommand and
// the code one when the subcommand failed. The run subcommand ends with the
// code two when it has no configuration file.
func dispatch(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case backupRole:
		if err := runBackup(args[1:]); err != nil {
			_, _ = fmt.Fprintf(stderr, "sqlite-relay %s: %v\n", backupRole, err)
			return 1
		}
	case slaveRole:
		if err := runSlave(args[1:]); err != nil {
			_, _ = fmt.Fprintf(stderr, "sqlite-relay %s: %v\n", slaveRole, err)
			return 1
		}
	case runCommand:
		if err := runRun(args[1:]); err != nil {
			if errors.Is(err, errUsage) {
				usage(stderr)
				return 2
			}
			_, _ = fmt.Fprintf(stderr, "sqlite-relay %s: %v\n", runCommand, err)
			return 1
		}
	case versionCommand:
		if err := runVersion(args[1:], stdout); err != nil {
			_, _ = fmt.Fprintf(stderr, "sqlite-relay %s: %v\n", versionCommand, err)
			return 1
		}
	default:
		usage(stderr)
		return 2
	}
	return 0
}

// usage writes the usage of the program into the writer.
func usage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: sqlite-relay <backup|slave|version> [flags]")
	_, _ = fmt.Fprintln(w, "       sqlite-relay run -config <path>")
}
