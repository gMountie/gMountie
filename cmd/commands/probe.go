//go:build linux || darwin

package commands

import (
	"errors"
	"os"
	"time"
)

// mountProbeTimeout bounds a stat of a possibly hung FUSE mountpoint. A mount
// whose server holds the connection but stopped answering blocks stat(2)
// forever, and `gmountie status` / `unmount` must not hang with it.
var mountProbeTimeout = 2 * time.Second

// errMountHung: the mountpoint did not answer a stat within mountProbeTimeout.
var errMountHung = errors.New("mount not responding")

// lstat is os.Lstat; a var so tests can make it block.
var lstat = os.Lstat

// probeStat is os.Lstat that gives up after mountProbeTimeout with
// errMountHung. The blocked stat is left behind: FUSE waits are killable, so it
// does not hold up the process's exit. A var so tests can substitute it.
var probeStat = func(path string) (os.FileInfo, error) {
	type result struct {
		fi  os.FileInfo
		err error
	}
	ch := make(chan result, 1)
	stat := lstat // read here: the goroutine may outlive a test's restore of lstat
	go func() {
		fi, err := stat(path)
		ch <- result{fi, err}
	}()
	select {
	case r := <-ch:
		return r.fi, r.err
	case <-time.After(mountProbeTimeout):
		return nil, errMountHung
	}
}
