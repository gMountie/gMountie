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

type ResolveBeneathSuite struct {
	suite.Suite
	rootDir string
	rootFd  int
}

func TestResolveBeneathSuite(t *testing.T) { suite.Run(t, new(ResolveBeneathSuite)) }

func (s *ResolveBeneathSuite) SetupTest() {
	s.rootDir = s.T().TempDir()
	s.Require().NoError(os.Mkdir(filepath.Join(s.rootDir, "sub"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(s.rootDir, "sub", "f.txt"), []byte("hi"), 0o644))
	// A dotfile whose name merely STARTS with ".." — a legal in-tree file, not
	// a traversal (CQ-L1).
	s.Require().NoError(os.WriteFile(filepath.Join(s.rootDir, "..bashrc"), []byte("rc"), 0o644))
	fd, err := unix.Open(s.rootDir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	s.Require().NoError(err)
	s.rootFd = fd
}

func (s *ResolveBeneathSuite) TearDownTest() { unix.Close(s.rootFd) }

func (s *ResolveBeneathSuite) TestResolvesTopLevel() {
	parentFd, leaf, err := resolveBeneath(s.rootFd, "sub")
	s.Require().NoError(err)
	defer unix.Close(parentFd)
	s.Equal("sub", leaf)
}

func (s *ResolveBeneathSuite) TestResolvesNestedReturnsParent() {
	parentFd, leaf, err := resolveBeneath(s.rootFd, "sub/f.txt")
	s.Require().NoError(err)
	defer unix.Close(parentFd)
	s.Equal("f.txt", leaf)
}

func (s *ResolveBeneathSuite) TestRejectsDotDotEscape() {
	_, _, err := resolveBeneath(s.rootFd, "../../etc/passwd")
	s.Require().ErrorIs(err, unix.EXDEV)
}

// TestDotDotPrefixNameIsLegal: CQ-L1 — a name like "..bashrc" merely starts
// with ".." but is not a traversal; it must resolve in-tree, not be rejected.
func (s *ResolveBeneathSuite) TestDotDotPrefixNameIsLegal() {
	parentFd, leaf, err := resolveBeneath(s.rootFd, "..bashrc")
	s.Require().NoError(err)
	defer unix.Close(parentFd)
	s.Equal("..bashrc", leaf)
}

// TestRejectsGenuineTraversalForms: the tightened guard still rejects every
// real traversal — a leading "../", an embedded "/../", and a bare "..".
func (s *ResolveBeneathSuite) TestRejectsGenuineTraversalForms() {
	for _, name := range []string{"../etc", "a/../b", "..", "/../etc"} {
		_, _, err := resolveBeneath(s.rootFd, name)
		s.Require().ErrorIs(err, unix.EXDEV, "name %q must be rejected", name)
	}
}

// TestLeadingSlashIsRelative: gMountie's wire paths may carry a leading
// "/" (the wire RPCs do; other callers don't). Both forms
// must address the same in-tree file; an absolute-looking path is NOT an
// escape — it just anchors at the volume root.
func (s *ResolveBeneathSuite) TestLeadingSlashIsRelative() {
	parentFd, leaf, err := resolveBeneath(s.rootFd, "/sub/f.txt")
	s.Require().NoError(err)
	defer unix.Close(parentFd)
	s.Equal("f.txt", leaf)
}

func (s *ResolveBeneathSuite) TestEmptyNameMeansRoot() {
	parentFd, leaf, err := resolveBeneath(s.rootFd, "")
	s.Require().NoError(err)
	defer unix.Close(parentFd)
	s.Equal(".", leaf, "empty name addresses the root itself")
}

// ConfinedOpenDirSuite covers OpenDir's per-entry attributes.
type ConfinedOpenDirSuite struct {
	suite.Suite
	rootDir string
	fs      *ConfinedLoopbackFileSystem
}

func TestConfinedOpenDirSuite(t *testing.T) { suite.Run(t, new(ConfinedOpenDirSuite)) }

func (s *ConfinedOpenDirSuite) SetupTest() {
	s.rootDir = s.T().TempDir()
	s.Require().NoError(os.Mkdir(filepath.Join(s.rootDir, "d"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(s.rootDir, "d", "f.txt"), []byte("hi"), 0o640))
	var err error
	s.fs, err = NewConfinedLoopbackFileSystem(s.rootDir)
	s.Require().NoError(err)
}

// TestEntriesStatRelativeToTheDirectory: entry attributes come from the
// volume's directory, never from a same-named path under the server's
// working directory (DirEntry.Info resolved "<leaf>/<entry>" against CWD).
func (s *ConfinedOpenDirSuite) TestEntriesStatRelativeToTheDirectory() {
	// A decoy "d/f.txt" under the CWD that is a DIRECTORY.
	cwd := s.T().TempDir()
	s.Require().NoError(os.MkdirAll(filepath.Join(cwd, "d", "f.txt"), 0o700))
	s.T().Chdir(cwd)

	entries, st := listDir(s.fs, context.Background(), "d", nil)
	s.Require().Equal(fuse.OK, st)
	s.Require().Len(entries, 1)
	var want unix.Stat_t
	s.Require().NoError(unix.Lstat(filepath.Join(s.rootDir, "d", "f.txt"), &want))
	s.Equal(want.Ino, entries[0].Ino, "ino of the volume's file")
	s.Equal(uint32(unix.S_IFREG|0o640), entries[0].Mode, "mode of the volume's file, not the decoy")
}

func (s *ConfinedOpenDirSuite) TearDownTest() {
	if s.fs != nil {
		_ = unix.Close(s.fs.rootFd)
	}
}

// FsyncPathSuite covers FsyncPath: the server side of fsync(2) on a mounted
// directory and of the write-cache fsync barrier.
type FsyncPathSuite struct {
	suite.Suite
	rootDir string
	fs      *ConfinedLoopbackFileSystem
}

func TestFsyncPathSuite(t *testing.T) { suite.Run(t, new(FsyncPathSuite)) }

func (s *FsyncPathSuite) SetupTest() {
	s.rootDir = s.T().TempDir()
	s.Require().NoError(os.Mkdir(filepath.Join(s.rootDir, "dir"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(s.rootDir, "dir", "f"), []byte("x"), 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(s.rootDir, "wonly"), []byte("x"), 0o200))
	fs, err := NewConfinedLoopbackFileSystem(s.rootDir)
	s.Require().NoError(err)
	s.fs = fs
}

func (s *FsyncPathSuite) TestSyncsFilesDirectoriesAndTheRoot() {
	ctx := &fuse.Caller{}
	for _, p := range []string{"dir/f", "dir", "", "wonly"} {
		s.Equal(fuse.OK, s.fs.FsyncPath(context.Background(), p, false, ctx), "fsync %q", p)
		s.Equal(fuse.OK, s.fs.FsyncPath(context.Background(), p, true, ctx), "fdatasync %q", p)
	}
}

func (s *FsyncPathSuite) TestMissingAndEscapingPathsFail() {
	ctx := &fuse.Caller{}
	s.Equal(fuse.ENOENT, s.fs.FsyncPath(context.Background(), "dir/missing", false, ctx))
	s.NotEqual(fuse.OK, s.fs.FsyncPath(context.Background(), "../outside", false, ctx), "confined: cannot reach above the root")
}

// TestOpeningAPipeDoesNotWait: open(2) of a FIFO blocks until the other end is
// there, and would hold a server thread for as long as a client likes.
func (s *ConfinedOpenDirSuite) TestOpeningAPipeDoesNotWait() {
	s.Require().NoError(unix.Mkfifo(filepath.Join(s.rootDir, "pipe"), 0o600))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, flags := range []uint32{unix.O_RDONLY, unix.O_WRONLY, unix.O_RDWR} {
			_, st := s.fs.Open(context.Background(), "pipe", flags, nil)
			s.Equal(unix.ENXIO, st)
		}
		s.fs.FsyncPath(context.Background(), "pipe", false, nil)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.Fail("still waiting for the other end of the pipe")
	}
}

// TestXattrsOfASymlink: they are its own, not those of the file it names.
func (s *ConfinedOpenDirSuite) TestXattrsOfASymlink() {
	const attr = "user.gmountie"
	target := filepath.Join(s.rootDir, "d", "f.txt")
	if err := unix.Setxattr(target, attr, []byte("target"), 0); err != nil {
		s.T().Skipf("no user xattrs here: %v", err)
	}
	for name, to := range map[string]string{"valid": "d/f.txt", "dangling": "gone", "absolute": "/etc/hostname", "outside": "../../x"} {
		s.Require().NoError(os.Symlink(to, filepath.Join(s.rootDir, name)))
		_, st := s.fs.GetXAttr(context.Background(), name, attr, nil)
		s.Equal(syscall.ENODATA, st, name)
		names, st := s.fs.ListXAttr(context.Background(), name, nil)
		s.Equal(fuse.OK, st, name)
		s.NotContains(names, attr, name)
		s.Equal(syscall.EPERM, s.fs.SetXAttr(context.Background(), name, attr, []byte("link"), 0, nil), "%s: Linux has no user xattrs on symlinks", name)
	}
	got, st := s.fs.GetXAttr(context.Background(), "d/f.txt", attr, nil)
	s.Equal(fuse.OK, st)
	s.Equal("target", string(got))
}
