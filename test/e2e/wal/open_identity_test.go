package wal_e2e

import (
	"os"
	"path/filepath"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// openWriter returns a client that holds d/f open (and nothing that tells it what
// other clients do), another client, and the directory on the server.
func (s *WalE2ESuite) openWriter() (b, a *walClientStack, fh backend.FileHandle, dir string) {
	tc, _, src, vol := s.newScenarioCtx()
	dir = filepath.Join(src, "d")
	s.Require().NoError(os.Mkdir(dir, 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "f"), []byte("old"), 0o644))
	b, a = newWALStack(s.T(), tc, "user", "pass", vol), newWALStack(s.T(), tc, "user", "pass", vol)
	s.T().Cleanup(b.Close)
	s.T().Cleanup(a.Close)
	fh, st := b.be.Open(bg(), "d/f", uint32(os.O_RDWR))
	s.Require().Equal(proto.FsError_FS_OK, st)
	return b, a, fh, dir
}

// write writes through fh under the grant, so that the write is deferred.
func (s *WalE2ESuite) write(c *walClientStack, fh backend.FileHandle, data string) {
	_, st := c.be.Write(bg(), fh, 0, []byte(data))
	s.Require().Equal(proto.FsError_FS_OK, st)
}

func (s *WalE2ESuite) content(path string) string {
	data, err := os.ReadFile(path)
	s.Require().NoError(err)
	return string(data)
}

// A deferred write names the file as the client knew it. Another client has
// given the name to another file by then.
func (s *WalE2ESuite) TestDeferredWriteFollowsARenamedFile() {
	b, a, fh, dir := s.openWriter()
	s.Require().Equal(proto.FsError_FS_OK, a.be.Rename(bg(), "d/f", "d/g", 0))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "f"), []byte("other"), 0o644))

	acquireGrant(s.T(), b, "d", 5*time.Second)
	s.write(b, fh, "new")
	s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
	s.Equal("other", s.content(filepath.Join(dir, "f")))
	s.Equal("new", s.content(filepath.Join(dir, "g")))
}

func (s *WalE2ESuite) TestDeferredWriteToADeletedFileIsNoError() {
	b, a, fh, dir := s.openWriter()
	s.Require().Equal(proto.FsError_FS_OK, a.be.Unlink(bg(), "d/f"))

	acquireGrant(s.T(), b, "d", 5*time.Second)
	s.write(b, fh, "new")
	s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
	s.NoFileExists(filepath.Join(dir, "f"))
	s.Equal(proto.FsError_FS_OK, b.be.Release(bg(), fh))
}

func (s *WalE2ESuite) TestDeferredWriteDoesNotFollowASymlink() {
	b, a, fh, dir := s.openWriter()
	s.Require().Equal(proto.FsError_FS_OK, a.be.Rename(bg(), "d/f", "d/g", 0))
	s.Require().NoError(os.Symlink("/etc/hostname", filepath.Join(dir, "f")))

	acquireGrant(s.T(), b, "d", 5*time.Second)
	s.write(b, fh, "new")
	s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
	s.Equal("new", s.content(filepath.Join(dir, "g")))
}

// The news that a file was renamed can come when writes to it wait already. They
// are found by file then, for what the handle reads, syncs and writes next.
func (s *WalE2ESuite) TestPendingWritesOfAFileThatLosesItsName() {
	for name, check := range map[string]func(b *walClientStack, fh backend.FileHandle, file string){
		"read": func(b *walClientStack, fh backend.FileHandle, _ string) {
			buf := make([]byte, 8)
			n, st := b.be.Read(bg(), fh, 0, buf)
			s.Equal(proto.FsError_FS_OK, st)
			s.Equal("one", string(buf[:n]))
		},
		"fsync": func(b *walClientStack, fh backend.FileHandle, file string) {
			s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
			s.Equal("one", s.content(file))
		},
		"newer write": func(b *walClientStack, fh backend.FileHandle, file string) {
			s.write(b, fh, "two")
			s.Equal(proto.FsError_FS_OK, b.be.Flush(bg(), fh))
			s.Equal(proto.FsError_FS_OK, b.coord.Fsync(bg()))
			s.Equal("two", s.content(file), "the older write must not land on it")
		},
	} {
		s.Run(name, func() {
			b, a, fh, dir := s.openWriter()
			s.Require().Equal(proto.FsError_FS_OK, a.be.Rename(bg(), "d/f", "d/g", 0))
			acquireGrant(s.T(), b, "d", 5*time.Second)
			s.write(b, fh, "one")
			s.Require().Equal(proto.FsError_FS_OK, b.be.Flush(bg(), fh))
			s.Require().Equal("old", s.content(filepath.Join(dir, "g")), "must be deferred")

			backend.NotifyRemoteChange(b.wire, backend.RemoteChange{
				Kind: backend.RemoteRenamed, Path: "d/f", NewPath: "d/g", File: backend.HandleID(fh),
			})
			s.Require().True(backend.Detached(fh))
			check(b, fh, filepath.Join(dir, "g"))
		})
	}
}

// A file created under a grant has no handle on the server. When the grant goes,
// it needs one: by name it would end up in whatever has the name later.
func (s *WalE2ESuite) TestFileCreatedUnderAGrantIsKeptWhenTheGrantEnds() {
	tc, _, src, vol := s.newScenarioCtx()
	dir := filepath.Join(src, "d")
	s.Require().NoError(os.Mkdir(dir, 0o755))
	b, a := newWALStack(s.T(), tc, "user", "pass", vol), newWALStack(s.T(), tc, "user", "pass", vol)
	s.T().Cleanup(b.Close)
	s.T().Cleanup(a.Close)

	acquireGrant(s.T(), b, "d", 5*time.Second)
	fh, _, st := b.be.Create(bg(), "d", "f", uint32(os.O_RDWR|os.O_CREATE), 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.write(b, fh, "one")
	s.Require().NoFileExists(filepath.Join(dir, "f"), "must be deferred")

	s.Require().Eventually(func() bool { // recalls b's grant
		return a.be.Rename(bg(), "d/f", "d/g", 0) == proto.FsError_FS_OK
	}, 5*time.Second, 20*time.Millisecond)
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "f"), []byte("other"), 0o644))

	s.write(b, fh, "two")
	s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
	s.Equal("other", s.content(filepath.Join(dir, "f")))
	s.Equal("two", s.content(filepath.Join(dir, "g")))

	acquireGrant(s.T(), b, "d", 10*time.Second)
	s.write(b, fh, "six")
	s.Equal(proto.FsError_FS_OK, b.be.Fsync(bg(), fh, 0))
	s.Equal("other", s.content(filepath.Join(dir, "f")))
	s.Equal("six", s.content(filepath.Join(dir, "g")))
	s.Equal(proto.FsError_FS_OK, b.be.Release(bg(), fh))
}
