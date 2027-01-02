// The file operations below are ported from go-fuse v2's
// nodefs.NewLoopbackFile (fuse/nodefs/files.go, files_linux.go,
// syscall_linux.go); go-fuse v3 removed the nodefs package. Behaviour is
// unchanged: OFD record locks, flock for FUSE_LK_FLOCK, Flush as
// close(dup(fd)), and a lazy fd read result.
//
// Copyright 2016 the Go-FUSE Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package io

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/hanwen/go-fuse/v3/fuse"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"golang.org/x/sys/unix"
)

// RawFdFile is an open file on the volume, backed by its *os.File. The
// fd-level server ops (copy_file_range, lseek) reach the raw descriptor
// through Raw; every other op runs on it here. Release closes the
// descriptor, after which Raw must not be used.
type RawFdFile struct {
	Raw *os.File

	// os.File is not threadsafe. Although fd themselves are constant during
	// the lifetime of an open file, the OS may reuse the fd number after it
	// is closed. When open races with another close, they may lead to
	// confusion as which file gets written in the end.
	mu sync.Mutex
}

var _ vfs.File = (*RawFdFile)(nil)

// NewRawFdFile wraps an already-open *os.File and takes ownership of it.
func NewRawFdFile(f *os.File) *RawFdFile {
	return &RawFdFile{Raw: f}
}

// OpenFlags returns the flags f is open with (access mode and O_APPEND), ok=false
// if f has no descriptor.
func OpenFlags(f vfs.File) (flags int, ok bool) {
	rf, isFd := f.(*RawFdFile)
	if !isFd {
		return 0, false
	}
	flags, err := unix.FcntlInt(rf.Raw.Fd(), unix.F_GETFL, 0)
	return flags, err == nil
}

func (r *RawFdFile) String() string {
	return fmt.Sprintf("RawFdFile(%s)", r.Raw.Name())
}

func (r *RawFdFile) Read(buf []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	r.mu.Lock()
	// This is not racy by virtue of the kernel properly synchronizing the
	// open/write/close.
	res := fuse.ReadResultFd(r.Raw.Fd(), off, len(buf))
	r.mu.Unlock()
	return res, fuse.OK
}

// Write is pwrite(2) on the raw fd. os.File.WriteAt refuses any file opened
// with O_APPEND — and the server keeps O_APPEND so appends from several
// clients land at the real end of file (#265): on an O_APPEND fd Linux's
// pwrite ignores off and appends atomically.
//
// It writes ALL of data or returns an error. A full disk or quota makes pwrite
// store only what fits and report success with a short count; the client has
// usually acknowledged these bytes to the application already, so a short
// count nobody can act on is lost data. Writing the rest gets the real errno.
func (r *RawFdFile) Write(data []byte, off int64) (uint32, syscall.Errno) {
	n, err := writeFull(func(b []byte, at int64) (int, error) {
		return unix.Pwrite(int(r.Raw.Fd()), b, at)
	}, data, off)
	return uint32(n), fuse.ToErrno(err)
}

// writeFull calls pwrite until data is written or pwrite fails.
func writeFull(pwrite func([]byte, int64) (int, error), data []byte, off int64) (int, error) {
	done := 0
	for {
		n, err := pwrite(data[done:], off+int64(done))
		if n > 0 {
			done += n
		}
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return done, err
		case done >= len(data):
			return done, nil
		case n <= 0:
			return done, unix.EIO // no progress and no reason: never spin
		}
	}
}

func (r *RawFdFile) Release() {
	r.mu.Lock()
	_ = r.Raw.Close()
	r.mu.Unlock()
}

// Flush may be called for each dup'd fd, so it must not really close the
// file: closing a dup of the fd flushes it.
func (r *RawFdFile) Flush() syscall.Errno {
	r.mu.Lock()
	newFd, err := syscall.Dup(int(r.Raw.Fd()))
	r.mu.Unlock()
	if err != nil {
		return fuse.ToErrno(err)
	}
	return fuse.ToErrno(syscall.Close(newFd))
}

func (r *RawFdFile) Fsync(int) syscall.Errno {
	r.mu.Lock()
	st := fuse.ToErrno(syscall.Fsync(int(r.Raw.Fd())))
	r.mu.Unlock()
	return st
}

func (r *RawFdFile) GetLk(_ uint64, lk *fuse.FileLock, _ uint32, out *fuse.FileLock) syscall.Errno {
	flk := syscall.Flock_t{}
	lk.ToFlockT(&flk)
	st := fuse.ToErrno(syscall.FcntlFlock(r.Raw.Fd(), unix.F_OFD_GETLK, &flk))
	out.FromFlockT(&flk)
	return st
}

// SetLkw polls instead of using the kernel's blocking call: that one cannot be
// interrupted, so every waiter whose client gave up or vanished would keep an OS
// thread and the file until the lock is free, which may be never.
func (r *RawFdFile) SetLkw(ctx context.Context, owner uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	const maxWait = 100 * time.Millisecond
	for wait := time.Millisecond; ; wait = min(2*wait, maxWait) {
		st := r.SetLk(owner, lk, flags)
		if st != syscall.EAGAIN && st != syscall.EACCES { // held by someone else (fcntl(2) allows both)
			return st
		}
		select {
		case <-ctx.Done():
			return syscall.EINTR
		case <-time.After(wait):
		}
	}
}

func (r *RawFdFile) SetLk(_ uint64, lk *fuse.FileLock, flags uint32) syscall.Errno {
	if flags&fuse.FUSE_LK_FLOCK != 0 {
		var op int
		switch lk.Typ {
		case syscall.F_RDLCK:
			op = syscall.LOCK_SH
		case syscall.F_WRLCK:
			op = syscall.LOCK_EX
		case syscall.F_UNLCK:
			op = syscall.LOCK_UN
		default:
			return fuse.EINVAL
		}
		return fuse.ToErrno(syscall.Flock(int(r.Raw.Fd()), op|syscall.LOCK_NB))
	}
	flk := syscall.Flock_t{}
	lk.ToFlockT(&flk)
	return fuse.ToErrno(syscall.FcntlFlock(r.Raw.Fd(), unix.F_OFD_SETLK, &flk))
}

// SetAttr applies in on the open file (vfs.ApplySetAttr's order).
func (r *RawFdFile) SetAttr(in *vfs.SetAttrIn) (bool, syscall.Errno) {
	return vfs.ApplySetAttr(rawAttr{r}, in)
}

// rawAttr is SetAttr's per-attribute steps on the descriptor.
type rawAttr struct{ r *RawFdFile }

func (a rawAttr) Truncate(size uint64) syscall.Errno {
	r := a.r
	r.mu.Lock()
	st := fuse.ToErrno(syscall.Ftruncate(int(r.Raw.Fd()), int64(size)))
	r.mu.Unlock()
	return st
}

func (a rawAttr) Chmod(mode uint32) syscall.Errno {
	r := a.r
	r.mu.Lock()
	st := fuse.ToErrno(r.Raw.Chmod(os.FileMode(mode)))
	r.mu.Unlock()
	return st
}

func (a rawAttr) Chown(uid, gid int) syscall.Errno {
	r := a.r
	r.mu.Lock()
	st := fuse.ToErrno(r.Raw.Chown(uid, gid))
	r.mu.Unlock()
	return st
}

func (r *RawFdFile) GetAttr(a *fuse.Attr) syscall.Errno {
	r.mu.Lock()
	err := statxAt(int(r.Raw.Fd()), "", a)
	r.mu.Unlock()
	return fuse.ToErrno(err)
}

// Utimens sets atime/mtime on the fd; a nil time is left unchanged
// (UTIME_OMIT).
func (a rawAttr) Utimens(atime, mtime *time.Time) syscall.Errno {
	r := a.r
	ts := [2]syscall.Timespec{utimeToTimespec(atime), utimeToTimespec(mtime)}
	r.mu.Lock()
	err := futimens(int(r.Raw.Fd()), &ts)
	r.mu.Unlock()
	return fuse.ToErrno(err)
}

func (r *RawFdFile) Allocate(off, size uint64, mode uint32) syscall.Errno {
	r.mu.Lock()
	err := syscall.Fallocate(int(r.Raw.Fd()), mode, int64(off), int64(size))
	r.mu.Unlock()
	return fuse.ToErrno(err)
}

// utimeToTimespec converts t for utimensat(2); nil means "leave unchanged"
// (UTIME_OMIT).
func utimeToTimespec(t *time.Time) syscall.Timespec {
	if t == nil {
		return syscall.Timespec{Nsec: unix.UTIME_OMIT}
	}
	ts := syscall.NsecToTimespec(t.UnixNano())
	if ts.Nsec < 0 { // golang.org/issue/12777
		ts.Nsec = 0
	}
	return ts
}

// futimens is utimensat(2) on the fd itself (a NULL path), which x/sys/unix
// does not expose.
func futimens(fd int, times *[2]syscall.Timespec) error {
	_, _, e1 := syscall.Syscall6(syscall.SYS_UTIMENSAT, uintptr(fd), 0, uintptr(unsafe.Pointer(times)), 0, 0, 0)
	if e1 != 0 {
		return e1
	}
	return nil
}
