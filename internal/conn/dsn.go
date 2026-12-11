package conn

import (
	"fmt"
	"net/url"
	"strings"
)

// ReadOnlyDSN turns a DSN into one that opens the database read only.
//
// The access mode of the URI replaces the one of the DSN: the connection
// never writes to the database. The URI parameters of the DSN are kept.
//
// The name of the database becomes a URI, because SQLite reads the access
// mode from a URI only.
func ReadOnlyDSN(dsn string) (string, error) {
	name, query, _ := strings.Cut(dsn, "?")
	if !strings.HasPrefix(name, "file:") {
		name = "file:" + url.PathEscape(name)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return "", fmt.Errorf("conn: DSN: %w", err)
	}
	values.Set("mode", "ro")
	return name + "?" + values.Encode(), nil
}
