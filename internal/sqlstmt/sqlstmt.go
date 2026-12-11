// Package sqlstmt tells what a statement of SQLite does.
//
// The statements that take over the transaction of a connection belong to
// the owner of the transaction. The owner refuses them, so that the code
// that runs inside a transaction cannot end it behind the back of the
// owner.
package sqlstmt

import "strings"

// TransactionControl reports whether the statement takes over the
// transaction of the connection.
//
// A statement that begins, ends or saves a transaction moves the boundary of
// the transaction. The owner of the transaction runs them itself.
func TransactionControl(query string) bool {
	switch FirstKeyword(query) {
	case "BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE":
		return true
	}
	return false
}

// FirstKeyword returns the first SQL keyword of a statement.
//
// The keyword is upper case. It is empty when the statement starts with
// something that is not a word.
func FirstKeyword(query string) string {
	s := query
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "--") {
			if i := strings.IndexByte(s, '\n'); i >= 0 {
				s = s[i+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			if i := strings.Index(s, "*/"); i >= 0 {
				s = s[i+2:]
				continue
			}
			return ""
		}
		break
	}
	end := 0
	for end < len(s) && (isLetter(s[end]) || s[end] == '_') {
		end++
	}
	return strings.ToUpper(s[:end])
}

// isLetter reports whether the byte is a letter of the SQL keywords.
func isLetter(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}
