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
		"\fCOMMIT":                     "COMMIT",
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
		"\fCOMMIT",
		// The statements of the query are checked one by one.
		"INSERT INTO t(v) VALUES('x'); COMMIT",
		"INSERT INTO t(v) VALUES('x');\nROLLBACK",
		"INSERT INTO t(v) VALUES('x'); SAVEPOINT sp",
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
		// A semicolon inside a string or a comment does not separate the
		// statements.
		"INSERT INTO t(v) VALUES('a;b')",
		"INSERT INTO t(v) VALUES('a') -- ; COMMIT",
		"INSERT INTO t(v) VALUES('a') /* ; COMMIT */",
		"INSERT INTO t(v) VALUES('COMMIT')",
		// A trigger holds statements of its own, and SQLite forbids the
		// transaction control in them.
		"CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log(v) VALUES('x'); END",
		"CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE c SET n = n + 1; END",
		"CREATE TABLE t(v TEXT DEFAULT 'trigger')",
	} {
		if TransactionControl(query) {
			t.Errorf("the statement %q is refused", query)
		}
	}
}
