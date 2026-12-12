package main

import (
	"fmt"
	"io"
)

// The build of the program. The linker sets the three values at build time:
// the flags are -X main.version, -X main.commit and -X main.date. A build
// that sets none of them reports the defaults.
var (
	// version is the version of the program.
	version = "dev"
	// commit is the commit of the build.
	commit = "none"
	// date is the moment of the build.
	date = "unknown"
)

// versionCommand is the name of the subcommand that reports the build.
const versionCommand = "version"

// runVersion writes the build of the program into the standard output.
func runVersion(stdout io.Writer) error {
	_, err := fmt.Fprintf(stdout, "sqlite-relay %s (commit %s, built %s)\n", version, commit, date)
	return err
}
