package conn

import (
	"database/sql/driver"
	"fmt"

	"github.com/mattn/go-sqlite3"
)

// pragmaInt runs a pragma that answers with a single integer.
func pragmaInt(conn *sqlite3.SQLiteConn, query string) (int64, error) {
	v, err := pragmaValue(conn, query)
	if err != nil {
		return 0, err
	}
	switch t := v.(type) {
	case int64:
		return t, nil
	case bool:
		if t {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, fmt.Errorf("conn: %q returned %T", query, v)
	}
}

// pragmaString runs a pragma that answers with a single string.
func pragmaString(conn *sqlite3.SQLiteConn, query string) (string, error) {
	v, err := pragmaValue(conn, query)
	if err != nil {
		return "", err
	}
	switch t := v.(type) {
	case string:
		return t, nil
	case []byte:
		return string(t), nil
	default:
		return "", fmt.Errorf("conn: %q returned %T", query, v)
	}
}

// pragmaValue runs a pragma and returns the value of its first column.
func pragmaValue(conn *sqlite3.SQLiteConn, query string) (any, error) {
	rows, err := conn.Query(query, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	dest := make([]driver.Value, 1)
	if err := rows.Next(dest); err != nil {
		return nil, fmt.Errorf("conn: %q: %w", query, err)
	}
	return dest[0], nil
}
