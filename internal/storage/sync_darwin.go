package storage

import (
	"errors"
	"os"
	"syscall"
)

// syncData flushes a file. On macOS os.File.Sync uses F_FULLFSYNC, which also
// empties the drive's write cache and blocks writers to the file for tens of
// milliseconds. Background flushing uses plain fsync(2): the data leaves the
// page cache, but a power cut can still lose what is in the drive's cache.
func syncData(f *os.File, full bool) error {
	if full {
		return f.Sync()
	}
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	// Control keeps the descriptor open if a truncation closes the file meanwhile.
	cerr := conn.Control(func(fd uintptr) {
		for err = syscall.Fsync(int(fd)); err == syscall.EINTR; err = syscall.Fsync(int(fd)) {
		}
	})
	return errors.Join(cerr, err)
}
