package main

import (
	"flag"
	"fmt"
	"io"
)

// The build of the program. The linker sets the three values at build time:
// the flags are -X main.version, -X main.commit and -X main.date. A build
// that sets none of them reports the defaults.
var (
	// version is the version of the program: the tag of the release.
	version = "dev"
	// commit is the commit of the build: the short hash of it.
	commit = "none"
	// date is the moment of the build, in UTC.
	date = "unknown"
)

// versionCommand is the name of the subcommand that reports the build.
const versionCommand = "version"

// runVersion writes the build of the program into the standard output.
//
// The subcommand parses no flag: a flag that it does not know ends the
// program with the code two and the usage, like the other subcommands.
func runVersion(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet(versionCommand, flag.ExitOnError)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: sqlite-relay version")
	}
	// The flag set ends the program on a flag it cannot parse: the error
	// of the parse never reaches the caller.
	_ = fs.Parse(args)
	_, err := fmt.Fprintf(stdout, "sqlite-relay %s (commit %s, built %s)\n", version, commit, date)
	return err
}
