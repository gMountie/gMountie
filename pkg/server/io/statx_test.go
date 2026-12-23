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
	"golang.org/x/sys/unix"
)

// StatxSuite tests that the server names files consistently: clients take two
// generations of one inode number for two files.
type StatxSuite struct {
	suite.Suite
	dir string
	fs  *ConfinedLoopbackFileSystem
}

func TestStatxSuite(t *testing.T) { suite.Run(t, new(StatxSuite)) }

func (s *StatxSuite) SetupTest() {
	s.dir = s.T().TempDir()
	fs, err := NewConfinedLoopbackFileSystem(s.dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = unix.Close(fs.rootFd) })
	s.fs = fs
}

// TestSameAsFstat: apart from the generation, nothing differs from fstat(2).
func (s *StatxSuite) TestSameAsFstat() {
	p := filepath.Join(s.dir, "f")
	s.Require().NoError(os.WriteFile(p, []byte("hello"), 0o640))
	s.Require().NoError(os.Symlink("f", filepath.Join(s.dir, "link")))
	for _, path := range []string{p, filepath.Join(s.dir, "link"), s.dir, "/dev/null"} {
		var st syscall.Stat_t
		s.Require().NoError(syscall.Lstat(path, &st))
		var want, got fuse.Attr
		want.FromStat(&st)
		s.Require().NoError(statxAt(unix.AT_FDCWD, path, &got))
		got.Flags = 0
		s.Equal(want, got, path)
	}
}

// TestEveryReplyAgrees: by path, by open file and in a listing.
func (s *StatxSuite) TestEveryReplyAgrees() {
	s.Require().NoError(os.WriteFile(filepath.Join(s.dir, "f"), []byte("hello"), 0o644))
	byPath, st := s.fs.GetAttr(context.Background(), "f", nil)
	s.Require().Equal(fuse.OK, st)
	f, st := s.fs.Open(context.Background(), "f", syscall.O_RDONLY, nil)
	s.Require().Equal(fuse.OK, st)
	defer f.Release()
	var byHandle fuse.Attr
	s.Require().Equal(fuse.OK, f.GetAttr(&byHandle))
	entries, st := listDirPlus(s.fs, context.Background(), "", false, nil)
	s.Require().Equal(fuse.OK, st)
	s.Require().Len(entries, 1)
	s.Equal(byPath.Flags, byHandle.Flags)
	s.Equal(byPath.Flags, entries[0].Attr.Flags)

	// It stays the same for as long as the file exists.
	s.Require().NoError(os.WriteFile(filepath.Join(s.dir, "f"), []byte("changed"), 0o644))
	s.Require().NoError(os.Rename(filepath.Join(s.dir, "f"), filepath.Join(s.dir, "g")))
	after, st := s.fs.GetAttr(context.Background(), "g", nil)
	s.Require().Equal(fuse.OK, st)
	s.Equal(byPath.Flags, after.Flags)
}

// TestGeneration does not depend on the file system the tests run on.
func (s *StatxSuite) TestGeneration() {
	seen := map[uint32]bool{}
	for i := range 1000 { // files created 4 ms (a kernel tick) apart
		ns := int64(i) * 4_000_000
		t := unix.StatxTimestamp{Sec: 1_800_000_000 + ns/1_000_000_000, Nsec: uint32(ns % 1_000_000_000)}
		g := generation(t)
		s.NotZero(g, "0 means unknown")
		s.False(seen[g], "two files share generation %d", g)
		s.Equal(g, generation(t))
		seen[g] = true
	}
	s.NotZero(generation(unix.StatxTimestamp{}))
}

// TestReusedInodeNumber: a file system may give the number of a deleted file to
// the next one (ext4 does; tmpfs does not, and then nothing is tested here).
func (s *StatxSuite) TestReusedInodeNumber() {
	p := filepath.Join(s.dir, "f")
	seen := map[uint64]uint32{}
	for range 20 {
		s.Require().NoError(os.WriteFile(p, nil, 0o644))
		a, st := s.fs.GetAttr(context.Background(), "f", nil)
		s.Require().Equal(fuse.OK, st)
		if a.Flags == 0 {
			s.T().Skip("this file system records no birth time")
		}
		if gen, again := seen[a.Ino]; again {
			s.NotEqual(gen, a.Flags, "inode %d is another file now", a.Ino)
		}
		seen[a.Ino] = a.Flags
		s.Require().NoError(os.Remove(p))
		time.Sleep(5 * time.Millisecond) // birth times have the resolution of the kernel's tick
	}
}
