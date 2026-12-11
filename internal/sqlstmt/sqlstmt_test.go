package sqlstmt

import "testing"

// TestTheFirstKeywordOfAStatement checks the keyword that a statement
// starts with.
func TestTheFirstKeywordOfAStatement(t *testing.T) {
	tests := map[string]string{
		"INSERT INTO t(v) VALUES('x')": "INSERT",
		"insert into t(v) values('x')": "INSERT",
		"  \t SELECT 1":                "SELECT",
		"-- a comment\nCOMMIT":         "COMMIT",
		"/* a comment */ BEGIN":        "BEGIN",
		"/* unclosed":                  "",
		"":                             "",
		"123":                          "",
	}
	for query, want := range tests {
		if got := FirstKeyword(query); got != want {
			t.Errorf("the statement %q starts with %q, want %q", query, got, want)
		}
	}
}

// TestTheStatementsThatTakeOverTheTransaction checks the statements that the
// owner of a transaction refuses.
func TestTheStatementsThatTakeOverTheTransaction(t *testing.T) {
	for _, query := range []string{
		"BEGIN",
		"COMMIT",
		"END",
		"ROLLBACK",
		"ROLLBACK TO sp",
		"SAVEPOINT sp",
		"RELEASE sp",
		"  commit  ",
		"-- a comment\nCOMMIT",
	} {
		if !TransactionControl(query) {
			t.Errorf("the statement %q is not recognized", query)
		}
	}
}

// TestTheStatementsOfTheWork checks that the statements that do the work
// are not mistaken for the statements that take over the transaction.
func TestTheStatementsOfTheWork(t *testing.T) {
	for _, query := range []string{
		"INSERT INTO t(v) VALUES('x')",
		"SELECT count(*) FROM t",
		"CREATE TABLE t(id INTEGER PRIMARY KEY)",
		"WITH x AS (SELECT 1) SELECT * FROM x",
		"PRAGMA foreign_keys",
		"UPDATE t SET v = 'y'",
		"DELETE FROM t",
	} {
		if TransactionControl(query) {
			t.Errorf("the statement %q is refused", query)
		}
	}
}
