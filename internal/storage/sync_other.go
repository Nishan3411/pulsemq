//go:build !darwin

package storage

import "os"

// syncData flushes a file. fsync(2) on Linux includes the drive's write cache,
// so there is no cheaper variant to choose.
func syncData(f *os.File, _ bool) error { return f.Sync() }
