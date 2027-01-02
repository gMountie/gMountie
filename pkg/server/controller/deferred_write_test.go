package controller

import (
	"os"
	"path/filepath"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/common/fserr"
	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

// deferredWrite makes d/f, applies change to it and then a deferred write of "new"
// that was made on the file while it was d/f. held is how the client still has it
// open (-1: not at all).
func (s *ApplySuite) deferredWrite(held int, superseded bool, change func(at func(string) string)) proto.FsError {
	s.dir = s.T().TempDir()
	at := func(name string) string { return filepath.Join(s.dir, name) }
	s.Require().NoError(os.Mkdir(at("d"), 0o755))
	s.Require().NoError(os.WriteFile(at("d/f"), []byte("old file"), 0o644))
	fs, caller := s.loopback(), CreateCaller(0, 0, 0)
	attr, st := fs.GetAttr(s.T().Context(), "d/f", createCaller(caller))
	s.Require().Zero(st)
	id := vfs.IDOf(attr)
	if !id.Known() {
		s.T().Skip("this file system has no birth times")
	}
	sess, err := s.sessionMgr.Get(s.sessionID)
	s.Require().NoError(err)
	if held >= 0 {
		f, st := fs.Open(s.T().Context(), "d/f", uint32(held), createCaller(caller))
		s.Require().Zero(st)
		defer sess.ReleaseFile(sess.RegisterFile(s.vol, "d/f", f))
	}
	change(at)
	return fserr.FromErrno(s.server.applyWrite(s.ctxWithSession(), fs, sess, s.vol, &proto.WriteOp{
		Volume: s.vol, Caller: caller, Path: "d/f", Data: []byte("new"), Ino: id.Ino, Generation: id.Generation,
	}, superseded))
}

func (s *ApplySuite) contentOf(name string) string {
	data, err := os.ReadFile(filepath.Join(s.dir, name))
	s.Require().NoError(err)
	return string(data)
}

// TestDeferredWriteFindsItsFile: the client has no usable handle on the server.
func (s *ApplySuite) TestDeferredWriteFindsItsFile() {
	for _, held := range []int{-1, syscall.O_RDONLY} {
		s.Equal(proto.FsError_FS_OK, s.deferredWrite(held, false, func(at func(string) string) {
			s.Require().NoError(os.Rename(at("d/f"), at("g")))
			s.Require().NoError(os.WriteFile(at("d/f"), []byte("other"), 0o444))
		}))
		s.Equal("new file", s.contentOf("g"))
		s.Equal("other", s.contentOf("d/f"))
		info, err := os.Stat(filepath.Join(s.dir, "d/f"))
		s.Require().NoError(err)
		s.Equal(os.FileMode(0o444), info.Mode(), "another file's mode is not touched")
	}
}

func (s *ApplySuite) TestDeferredWriteToADeletedFile() {
	remove := func(at func(string) string) {
		s.Require().NoError(os.Remove(at("d/f")))
		s.Require().NoError(os.WriteFile(at("keep"), []byte("other"), 0o644))
	}
	s.Equal(proto.FsError_FS_ENOENT, s.deferredWrite(-1, false, remove))
	s.Equal(proto.FsError_FS_OK, s.deferredWrite(syscall.O_RDWR, false, remove), "it is still open")
	s.Equal("other", s.contentOf("keep"))
}

// TestDeferredWriteKeepsItsOffset: a descriptor that appends would ignore it.
func (s *ApplySuite) TestDeferredWriteKeepsItsOffset() {
	s.Equal(proto.FsError_FS_OK, s.deferredWrite(syscall.O_WRONLY|syscall.O_APPEND, false, func(at func(string) string) {
		s.Require().NoError(os.Rename(at("d/f"), at("g")))
	}))
	s.Equal("new file", s.contentOf("g"))
}

// TestSupersededWriteDoesNotGoLooking: it may have been applied before, with a
// later op of the same client that moved the file on.
func (s *ApplySuite) TestSupersededWriteDoesNotGoLooking() {
	s.Equal(proto.FsError_FS_ENOENT, s.deferredWrite(syscall.O_RDWR, true, func(at func(string) string) {
		s.Require().NoError(os.Rename(at("d/f"), at("g")))
	}))
	s.Equal("old file", s.contentOf("g"))
}
