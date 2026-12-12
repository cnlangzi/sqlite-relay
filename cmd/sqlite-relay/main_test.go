package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestTheProgramWithoutARoleReportsTheUsage checks that the program without
// a subcommand ends with the code two and reports the usage.
func TestTheProgramWithoutARoleReportsTheUsage(t *testing.T) {
	var stderr bytes.Buffer

	if code := dispatch(nil, &stderr); code != 2 {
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
	var stderr bytes.Buffer

	if code := dispatch([]string{"bogus"}, &stderr); code != 2 {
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
	var stderr bytes.Buffer

	if code := dispatch([]string{backupRole}, &stderr); code != 1 {
		t.Fatalf("the exit code is %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "sqlite-relay "+backupRole+": ") {
		t.Fatalf("the failure does not name the role: %q", stderr.String())
	}
}
