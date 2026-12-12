package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestTheProgramWithoutARoleReportsTheUsage checks that the program without
// a subcommand ends with the code two and reports the usage.
func TestTheProgramWithoutARoleReportsTheUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := dispatch(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("the exit code is %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "usage: sqlite-relay") {
		t.Fatalf("the usage is not in the standard error: %q", stderr.String())
	}
}

// TestTheProgramWithAnUnknownRoleReportsTheUsage checks that the program
// with a subcommand that is no role ends with the code two and reports the
// usage.
func TestTheProgramWithAnUnknownRoleReportsTheUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := dispatch([]string{"bogus"}, &stdout, &stderr); code != 2 {
		t.Fatalf("the exit code is %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "usage: sqlite-relay") {
		t.Fatalf("the usage is not in the standard error: %q", stderr.String())
	}
}

// TestTheProgramWithAnIncompleteRoleFails checks that the program with a role
// whose flags do not name the deployment ends with the code one and names
// the role of the failure.
func TestTheProgramWithAnIncompleteRoleFails(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := dispatch([]string{backupRole}, &stdout, &stderr); code != 1 {
		t.Fatalf("the exit code is %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "sqlite-relay "+backupRole+": ") {
		t.Fatalf("the failure does not name the role: %q", stderr.String())
	}
}

// TestTheProgramReportsItsBuild checks that the version subcommand writes the
// build of the program into the standard output.
func TestTheProgramReportsItsBuild(t *testing.T) {
	var stdout, stderr bytes.Buffer

	version, commit, date = "v1.2.3", "abc1234", "2026-12-12T00:00:00Z"
	t.Cleanup(func() { version, commit, date = "dev", "none", "unknown" })

	if code := dispatch([]string{versionCommand}, &stdout, &stderr); code != 0 {
		t.Fatalf("the exit code is %d, want 0: %q", code, stderr.String())
	}
	want := "sqlite-relay v1.2.3 (commit abc1234, built 2026-12-12T00:00:00Z)\n"
	if stdout.String() != want {
		t.Fatalf("the standard output is %q, want %q", stdout.String(), want)
	}
}
