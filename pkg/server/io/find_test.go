package io

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"go.gmountie.dev/gmountie/pkg/server/vfs"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/suite"
	"golang.org/x/sys/unix"
)

type FindSuite struct {
	suite.Suite
	dir string
	fs  *ConfinedLoopbackFileSystem
}

func TestFindSuite(t *testing.T) { suite.Run(t, new(FindSuite)) }

func (s *FindSuite) SetupTest() {
	s.dir = s.T().TempDir()
	fs, err := NewConfinedLoopbackFileSystem(s.dir)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = unix.Close(fs.rootFd) })
	s.fs = fs
	for _, d := range []string{"a/b/c", "x/y"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(s.dir, d), 0o755))
	}
}

func (s *FindSuite) file(name string) vfs.FileID {
	s.Require().NoError(os.WriteFile(filepath.Join(s.dir, name), []byte(name), 0o644))
	attr, st := s.fs.GetAttr(context.Background(), name, nil)
	s.Require().Equal(fuse.OK, st)
	return vfs.IDOf(attr)
}

func (s *FindSuite) find(id vfs.FileID, hint string) (string, syscall.Errno) {
	return s.fs.Find(context.Background(), id, hint, nil)
}

func (s *FindSuite) TestWhereverItIs() {
	id := s.file("a/b/c/f")
	for _, hint := range []string{"a/b/c/f", "a/b/c/old", "x/y/f", "f", "gone/f", ""} {
		name, st := s.find(id, hint)
		s.Equal(fuse.OK, st, hint)
		s.Equal("a/b/c/f", name, hint)
	}
}

// TestBesideTheHintFirst: of two names, the one the client is likely to mean.
func (s *FindSuite) TestBesideTheHintFirst() {
	id := s.file("f")
	s.Require().NoError(os.Link(filepath.Join(s.dir, "f"), filepath.Join(s.dir, "x/y/g")))
	name, _ := s.find(id, "x/y/old")
	s.Equal("x/y/g", name)
}

func (s *FindSuite) TestNotFound() {
	id := s.file("f")
	other := id
	other.Generation++
	_, st := s.find(other, "f")
	s.Equal(syscall.ESTALE, st, "the number of a later file")
	s.Require().NoError(os.Remove(filepath.Join(s.dir, "f")))
	_, st = s.find(id, "f")
	s.Equal(syscall.ESTALE, st)
}

// TestStaysInside: a symlink is not a way out of the volume.
func (s *FindSuite) TestStaysInside() {
	outside := s.T().TempDir()
	s.Require().NoError(os.WriteFile(filepath.Join(outside, "f"), nil, 0o644))
	var a fuse.Attr
	s.Require().NoError(statxAt(unix.AT_FDCWD, filepath.Join(outside, "f"), &a))
	s.Require().NoError(os.Symlink(outside, filepath.Join(s.dir, "x/out")))
	for _, hint := range []string{"f", "x/out/f", "../f"} {
		_, st := s.find(vfs.IDOf(&a), hint)
		s.Equal(syscall.ESTALE, st, hint)
	}
}

func (s *FindSuite) TestGivesUp() {
	id := s.file("a/b/c/f")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, st := s.fs.Find(ctx, id, "x/y/f", nil)
	s.Equal(syscall.ESTALE, st)
}
