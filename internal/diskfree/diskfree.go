// Package diskfree reports the space that is left on a volume.
//
// The primary database, the spool and the snapshots of a relay may live on
// different volumes: the space that is left on the volume of the spool says
// nothing about the space that is left on the volume of the primary
// database.
package diskfree

import (
	"os"
	"path/filepath"
	"syscall"
)

// Space returns the bytes that are left on the volume that holds the path.
//
// The path may be a file or a directory: the volume of the file is the volume
// of the directory that holds it.
//
// It reports an error when the state of the volume cannot be read: the
// caller has to treat the space as unknown then.
func Space(path string) (free, total uint64, err error) {
	dir := path
	if info, err := os.Stat(path); err == nil && !info.IsDir() {
		dir = filepath.Dir(path)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	return st.Bavail * uint64(st.Bsize), st.Blocks * uint64(st.Bsize), nil
}
