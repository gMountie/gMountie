package controller

import (
	"os"
	"path/filepath"
	"syscall"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverio "go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"

	"github.com/stretchr/testify/mock"
)

// TestReopenFindsTheFile: after a restart a client asks for the file it had
// open. It must get that one wherever it is now, and never another.
func (s *RpcFileServerTestSuite) TestReopenFindsTheFile() {
	dir := s.T().TempDir()
	at := func(name string) string { return filepath.Join(dir, name) }
	fs, err := serverio.NewConfinedLoopbackFileSystem(dir)
	s.Require().NoError(err)
	s.fsService.On("BindIdentity", mock.Anything, "testVolume", mock.Anything).Return(fs, service.Identity{}, nil)
	open := func(id string, ino, gen uint64) *proto.OpenReply {
		reply, err := s.server.Open(testAuthedCtx("test-user"), &proto.OpenRequest{
			Volume: "testVolume", Path: "d/f", Flags: syscall.O_RDWR, Caller: CreateCaller(0, 0, 0),
			SessionId: s.sessionID, RequestId: id, Ino: ino, Generation: uint32(gen),
		})
		s.Require().NoError(err)
		return reply
	}
	s.Require().NoError(os.MkdirAll(at("d"), 0o755))
	s.Require().NoError(os.MkdirAll(at("e/deep"), 0o755))
	s.Require().NoError(os.WriteFile(at("d/f"), []byte("mine"), 0o644))
	first := open("first", 0, 0)
	s.Require().Equal(proto.FsError_FS_OK, first.Status)
	s.Require().NotNil(first.Attributes)
	s.Equal(uint64(4), first.Attributes.Size)
	s.Equal(first.Ino, first.Attributes.Ino)
	ino, gen := first.Ino, uint64(first.Generation)
	if gen == 0 {
		s.T().Skip("this file system has no birth times")
	}

	s.Require().NoError(os.Rename(at("d/f"), at("e/deep/g")))
	for name, take := range map[string]func() error{
		"nothing":     func() error { return nil },
		"a file":      func() error { return os.WriteFile(at("d/f"), []byte("theirs"), 0o644) },
		"a directory": func() error { return os.Mkdir(at("d/f"), 0o755) },
		"a symlink":   func() error { return os.Symlink("nowhere", at("d/f")) },
	} {
		s.Require().NoError(take(), name)
		reply := open(name, ino, gen)
		s.Equal(proto.FsError_FS_OK, reply.Status, "the old name is %s", name)
		s.Equal(ino, reply.Ino, name)
		s.Equal("e/deep/g", reply.Path, name)
		s.Require().NoError(os.RemoveAll(at("d/f")))
	}

	s.Require().NoError(os.WriteFile(at("d/f"), []byte("theirs"), 0o644))
	s.Equal(proto.FsError_FS_ESTALE, open("other generation", ino, gen+1).Status, "a later file with this number")
	s.Require().NoError(os.Remove(at("e/deep/g")))
	s.Equal(proto.FsError_FS_ESTALE, open("deleted", ino, gen).Status)
}
