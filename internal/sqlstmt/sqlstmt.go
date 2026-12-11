// Package sqlstmt tells what a statement of SQLite does.
//
// The statements that take over the transaction of a connection belong to
// the owner of the transaction. The owner refuses them, so that the code
// that runs inside a transaction cannot end it behind the back of the
// owner.
package sqlstmt

import "strings"

// TransactionControl reports whether one of the statements of the query
// takes over the transaction of the connection.
//
// A statement that begins, ends or saves a transaction moves the boundary of
// the transaction. The owner of the transaction runs them itself.
func TransactionControl(query string) bool {
	trigger := false
	for _, statement := range statements(query) {
		keyword := FirstKeyword(statement)
		if trigger {
			// The body of a trigger holds statements of its own, and
			// SQLite forbids the transaction control in it.
			if keyword == "END" {
				trigger = false
			}
			continue
		}
		if keyword == "CREATE" && hasWord(statement, "TRIGGER") {
			trigger = true
			continue
		}
		switch keyword {
		case "BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE":
			return true
		}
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
		s = strings.TrimLeft(s, " \t\r\n\f\v")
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
	for end < len(s) && (IsLetter(rune(s[end])) || s[end] == '_') {
		end++
	}
	return strings.ToUpper(s[:end])
}

// IsLetter reports whether the rune is a letter of the SQL keywords.
func IsLetter(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
}

// statements splits the query into the statements it holds.
//
// A semicolon separates the statements. A semicolon inside a string or a
// comment does not.
func statements(query string) []string {
	var out []string
	start := 0
	for i := 0; i < len(query); i++ {
		switch c := query[i]; c {
		case '\'', '"', '`':
			i = skipQuoted(query, i)
		case '[':
			i = skipBracket(query, i)
		case '-':
			if i+1 < len(query) && query[i+1] == '-' {
				i = skipLine(query, i)
			}
		case '/':
			if i+1 < len(query) && query[i+1] == '*' {
				i = skipBlock(query, i)
			}
		case ';':
			out = append(out, query[start:i])
			start = i + 1
		}
	}
	if start < len(query) {
		out = append(out, query[start:])
	}
	return out
}

// hasWord reports whether the statement holds the word outside of its
// strings and its comments.
func hasWord(statement, word string) bool {
	for i := 0; i < len(statement); {
		switch c := statement[i]; {
		case c == '\'' || c == '"' || c == '`':
			i = skipQuoted(statement, i) + 1
		case c == '[':
			i = skipBracket(statement, i) + 1
		case c == '-' && i+1 < len(statement) && statement[i+1] == '-':
			i = skipLine(statement, i) + 1
		case c == '/' && i+1 < len(statement) && statement[i+1] == '*':
			i = skipBlock(statement, i) + 1
		case IsLetter(rune(c)) || c == '_':
			j := i
			for j < len(statement) && (IsLetter(rune(statement[j])) || statement[j] == '_') {
				j++
			}
			if strings.EqualFold(statement[i:j], word) {
				return true
			}
			i = j
		default:
			i++
		}
	}
	return false
}

// skipQuoted returns the place of the quote that ends the quoted text that
// starts at the place.
func skipQuoted(query string, i int) int {
	quote := query[i]
	for j := i + 1; j < len(query); j++ {
		if query[j] != quote {
			continue
		}
		if j+1 < len(query) && query[j+1] == quote {
			// The quote is doubled inside the text.
			j++
			continue
		}
		return j
	}
	return len(query) - 1
}

// skipBracket returns the place of the bracket that ends the quoted
// identifier that starts at the place.
func skipBracket(query string, i int) int {
	for j := i + 1; j < len(query); j++ {
		if query[j] == ']' {
			return j
		}
	}
	return len(query) - 1
}

// skipLine returns the place of the newline that ends the line comment that
// starts at the place.
func skipLine(query string, i int) int {
	if j := strings.IndexByte(query[i:], '\n'); j >= 0 {
		return i + j
	}
	return len(query) - 1
}

// skipBlock returns the place of the star that ends the block comment that
// starts at the place.
func skipBlock(query string, i int) int {
	if j := strings.Index(query[i+2:], "*/"); j >= 0 {
		return i + 2 + j
	}
	return len(query) - 1
}
