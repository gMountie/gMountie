package io

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
	"golang.org/x/sys/unix"
)

// RawFdFileSuite pins the file ops RawFdFile ported from go-fuse v2's
// nodefs loopback file: results, lock flavours (OFD record locks, flock for
// FUSE_LK_FLOCK), "nil time = unchanged", and EBADF after Release.
type RawFdFileSuite struct {
	suite.Suite
	path string
}

func TestRawFdFileSuite(t *testing.T) { suite.Run(t, new(RawFdFileSuite)) }

func (s *RawFdFileSuite) SetupTest() {
	s.path = filepath.Join(s.T().TempDir(), "f")
	s.Require().NoError(os.WriteFile(s.path, []byte("0123456789"), 0o644))
}

// open returns a RawFdFile on s.path; each call is its own open file
// description.
func (s *RawFdFileSuite) open() *RawFdFile {
	f, err := os.OpenFile(s.path, os.O_RDWR, 0)
	s.Require().NoError(err)
	r := NewRawFdFile(f)
	s.T().Cleanup(r.Release)
	return r
}

func (s *RawFdFileSuite) attr(r *RawFdFile) fuse.Attr {
	var a fuse.Attr
	s.Require().Equal(fuse.OK, r.GetAttr(&a))
	return a
}

func (s *RawFdFileSuite) read(r *RawFdFile, n int, off int64) []byte {
	res, st := r.Read(make([]byte, n), off)
	s.Require().Equal(fuse.OK, st)
	b, st := res.Bytes(make([]byte, n))
	s.Require().Equal(fuse.OK, st)
	return b
}

func (s *RawFdFileSuite) TestReadWriteTruncateAllocate() {
	r := s.open()
	s.Equal([]byte("4567"), s.read(r, 4, 4))
	s.Empty(s.read(r, 4, 50), "read past EOF is empty")

	n, st := r.Write([]byte("abc"), 3)
	s.Equal(fuse.OK, st)
	s.Equal(uint32(3), n)
	s.Equal([]byte("012abc6789"), s.read(r, 10, 0))

	s.Equal(fuse.OK, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_SIZE, Size: 4}))
	s.Equal(uint64(4), s.attr(r).Size)

	s.Equal(fuse.OK, r.Allocate(0, 64<<10, 0))
	s.Equal(uint64(64<<10), s.attr(r).Size)
	s.Equal(fuse.OK, r.Allocate(4096, 4096, unix.FALLOC_FL_KEEP_SIZE|unix.FALLOC_FL_PUNCH_HOLE))
	s.Equal(uint64(64<<10), s.attr(r).Size, "punching a hole keeps the size")

	s.Equal(fuse.OK, r.Fsync(0))
	s.Equal(fuse.OK, r.Flush())
	s.Equal(fuse.OK, r.Flush(), "flush may run once per closed descriptor")
	s.Equal([]byte("012a"), s.read(r, 4, 0), "flush must not close the file")
}

func (s *RawFdFileSuite) TestChmodChownUtimens() {
	r := s.open()
	s.Equal(fuse.OK, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_MODE, Mode: 0o600}))
	s.Equal(uint32(0o600), s.attr(r).Mode&0o7777)
	s.Equal(fuse.OK, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_UID | fuse.FATTR_GID, Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}))

	atime := time.Unix(1_600_000_000, 0)
	s.Equal(fuse.OK, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_ATIME, Atime: &atime}))
	mtime := time.Unix(1_700_000_000, 123)
	s.Equal(fuse.OK, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_MTIME, Mtime: &mtime}))
	a := s.attr(r)
	s.Equal(uint64(1_700_000_000), a.Mtime)
	s.Equal(uint32(123), a.Mtimensec)
	s.Equal(uint64(1_600_000_000), a.Atime, "a nil atime must leave it unchanged")
}

// Record locks are OFD locks: they belong to the open file description, so
// a second open of the same file sees the first one's lock.
func (s *RawFdFileSuite) TestRecordLocksAreOFD() {
	a, b := s.open(), s.open()
	wr := &fuse.FileLock{Start: 0, End: 9, Typ: syscall.F_WRLCK}

	s.Equal(fuse.OK, a.SetLk(1, wr, 0))
	var out fuse.FileLock
	s.Equal(fuse.OK, a.GetLk(1, wr, 0, &out))
	s.Equal(uint32(syscall.F_UNLCK), out.Typ, "a lock never conflicts with its own description")
	s.Equal(fuse.OK, b.GetLk(1, wr, 0, &out))
	s.Equal(uint32(syscall.F_WRLCK), out.Typ, "another description sees the lock")
	s.Equal(syscall.EAGAIN, b.SetLk(1, wr, 0))

	s.Equal(fuse.OK, a.SetLkw(s.T().Context(), 1, &fuse.FileLock{Start: 0, End: 9, Typ: syscall.F_UNLCK}, 0))
	s.Equal(fuse.OK, b.SetLk(1, wr, 0), "unlocked: the other description can lock")
}

func (s *RawFdFileSuite) TestFlockLocks() {
	a, b := s.open(), s.open()
	ex := &fuse.FileLock{Typ: syscall.F_WRLCK}
	s.Equal(fuse.OK, a.SetLk(1, ex, fuse.FUSE_LK_FLOCK))
	s.Equal(syscall.EWOULDBLOCK, b.SetLk(1, ex, fuse.FUSE_LK_FLOCK))
	s.Equal(fuse.OK, a.SetLk(1, &fuse.FileLock{Typ: syscall.F_UNLCK}, fuse.FUSE_LK_FLOCK))
	s.Equal(fuse.OK, b.SetLk(1, ex, fuse.FUSE_LK_FLOCK))
	s.Equal(syscall.EINVAL, b.SetLk(1, &fuse.FileLock{Typ: 99}, fuse.FUSE_LK_FLOCK))
}

// TestWriteFullNeverReportsAShortWrite: pwrite on a full disk stores what fits
// and reports success. The rest must be written, or the errno returned.
func (s *RawFdFileSuite) TestWriteFullNeverReportsAShortWrite() {
	var stored []byte
	capacity := 5
	pwrite := func(b []byte, off int64) (int, error) {
		s.Equal(int64(10+len(stored)), off)
		room := capacity - len(stored)
		if room == 0 {
			return -1, unix.ENOSPC
		}
		n := min(len(b), room, 2)
		stored = append(stored, b[:n]...)
		return n, nil
	}
	n, err := writeFull(pwrite, []byte("12345"), 10)
	s.Require().NoError(err)
	s.Equal(5, n)
	s.Equal("12345", string(stored))

	stored = nil
	n, err = writeFull(pwrite, []byte("12345678"), 10)
	s.Require().ErrorIs(err, unix.ENOSPC)
	s.Equal(5, n)

	_, err = writeFull(func([]byte, int64) (int, error) { return 0, nil }, []byte("x"), 0)
	s.ErrorIs(err, unix.EIO, "no progress must not spin")
}

func (s *RawFdFileSuite) TestOpsAfterReleaseAreEBADF() {
	r := s.open()
	r.Release()
	var a fuse.Attr
	s.Equal(syscall.EBADF, r.GetAttr(&a))
	s.Equal(syscall.EBADF, fileSet(r, &vfs.SetAttrIn{Valid: fuse.FATTR_SIZE, Size: 0}))
	s.Equal(syscall.EBADF, r.Fsync(0))
	s.Equal(syscall.EBADF, r.Flush())
}

// TestBlockedLockWaitEndsWithItsContext: a client that gave up must not leave a
// waiter behind on the server, and a waiter must get the lock once it is free.
func (s *RawFdFileSuite) TestBlockedLockWaitEndsWithItsContext() {
	for _, flags := range []uint32{0, fuse.FUSE_LK_FLOCK} {
		a, b := s.open(), s.open()
		wr := &fuse.FileLock{Start: 0, End: 9, Typ: syscall.F_WRLCK}
		s.Equal(fuse.OK, a.SetLk(1, wr, flags))

		ctx, cancel := context.WithCancel(s.T().Context())
		waited := make(chan syscall.Errno, 1)
		go func() { waited <- b.SetLkw(ctx, 2, wr, flags) }()
		cancel()
		select {
		case st := <-waited:
			s.Equal(syscall.EINTR, st)
		case <-time.After(5 * time.Second):
			s.FailNow("the wait outlived its context")
		}

		go func() { waited <- b.SetLkw(s.T().Context(), 2, wr, flags) }()
		time.Sleep(5 * time.Millisecond)
		s.Equal(fuse.OK, a.SetLk(1, &fuse.FileLock{Start: 0, End: 9, Typ: syscall.F_UNLCK}, flags))
		s.Equal(fuse.OK, <-waited)
	}
}
