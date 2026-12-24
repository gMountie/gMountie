package wal_e2e

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
	serverapp "go.gmountie.dev/gmountie/pkg/server"
	"go.gmountie.dev/gmountie/pkg/server/watermark"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// newDelegated returns a client that holds "d", and the server's folder.
func (s *WalE2ESuite) newDelegated(files map[string]string, opts ...utils.TestOptions) (*walClientStack, string) {
	tc, _, src, vol := s.newScenarioCtx(opts...)
	dir := filepath.Join(src, "d")
	s.Require().NoError(os.Mkdir(dir, 0o755))
	for name, content := range files {
		s.Require().NoError(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644))
	}
	cs := newWALStack(s.T(), tc, "user", "pass", vol)
	s.T().Cleanup(cs.Close)
	acquireGrant(s.T(), cs, "d", 5*time.Second)
	return cs, dir
}

func (s *WalE2ESuite) ok(st proto.FsError) {
	s.T().Helper()
	s.Require().Equal(proto.FsError_FS_OK, st)
}

func (s *WalE2ESuite) put(cs *walClientStack, fh backend.FileHandle, off int64, data string) {
	s.T().Helper()
	_, st := cs.be.Write(bg(), fh, off, []byte(data))
	s.ok(st)
}

func (s *WalE2ESuite) readAll(cs *walClientStack, fh backend.FileHandle) string {
	s.T().Helper()
	buf := make([]byte, 100)
	n, st := cs.be.Read(bg(), fh, 0, buf)
	s.ok(st)
	return string(buf[:n])
}

func (s *WalE2ESuite) onServer(dir, name string) string {
	b, err := os.ReadFile(filepath.Join(dir, name))
	s.Require().NoError(err)
	return string(b)
}

// TestFsyncReachesTheServer: for a file that was there before, a small write can
// still be in the handle's buffer, or in that of another handle.
func (s *WalE2ESuite) TestFsyncReachesTheServer() {
	cs, dir := s.newDelegated(map[string]string{"f": "old", "g": "old"})
	one, st := cs.be.Open(bg(), "d/f", uint32(os.O_RDWR))
	s.ok(st)
	s.put(cs, one, 0, "new")
	s.ok(cs.be.Fsync(bg(), one, 0))
	s.Equal("new", s.onServer(dir, "f"))

	two, st := cs.be.Open(bg(), "d/f", uint32(os.O_RDWR))
	s.ok(st)
	s.put(cs, one, 3, "er")
	s.ok(cs.be.Fsync(bg(), two, 0))
	s.Equal("newer", s.onServer(dir, "f"))
	s.ok(cs.be.Release(bg(), one))
	s.ok(cs.be.Release(bg(), two))
}

// TestFileThatLosesItsNameStaysOpen: created through the cache and on the server
// already, or there before; unlinked, or replaced.
func (s *WalE2ESuite) TestFileThatLosesItsNameStaysOpen() {
	cs, dir := s.newDelegated(map[string]string{"old": "content"})
	replace := func(name string) {
		tmp, _, st := cs.be.Create(bg(), "d", "tmp", uint32(os.O_RDWR), 0o644)
		s.ok(st)
		s.put(cs, tmp, 0, "another")
		s.ok(cs.be.Rename(bg(), "d/tmp", name, 0))
		s.ok(cs.be.Release(bg(), tmp))
	}
	unlink := func(name string) { s.ok(cs.be.Unlink(bg(), name)) }
	for i, lose := range []func(string){replace, unlink} {
		name := []string{"a", "b"}[i]
		fh, _, st := cs.be.Create(bg(), "d", name, uint32(os.O_RDWR), 0o644)
		s.ok(st)
		s.put(cs, fh, 0, "content")
		s.ok(cs.coord.Fsync(bg()))
		lose("d/" + name)
		s.Equal("content", s.readAll(cs, fh))
		s.put(cs, fh, 7, "!")
		s.Equal("content!", s.readAll(cs, fh))
		a, st := cs.be.FGetAttr(bg(), fh)
		s.ok(st)
		s.Equal(uint64(8), a.Size)
		s.ok(cs.coord.Fsync(bg()))
		s.Equal("content!", s.readAll(cs, fh), "after the change is on the server")
		s.ok(cs.be.Flush(bg(), fh))
		s.ok(cs.be.Release(bg(), fh))
	}
	fh, st := cs.be.Open(bg(), "d/old", uint32(os.O_RDWR))
	s.ok(st)
	replace("d/old")
	s.Equal("content", s.readAll(cs, fh), "not the bytes that wait under its name")
	s.ok(cs.be.Release(bg(), fh))

	s.ok(cs.coord.Fsync(bg()))
	s.Equal("another", s.onServer(dir, "a"))
	s.Equal("another", s.onServer(dir, "old"))
	s.NoFileExists(filepath.Join(dir, "b"))
}

// failingStore fails one Advance: the server has applied the ops and dies before
// it has recorded them.
type failingStore struct {
	*memWatermarkStore
	calls, fail atomic.Int64
}

func (f *failingStore) Advance(k watermark.Key, wm uint64) error {
	if f.calls.Add(1) == f.fail.Load() {
		return status.Error(codes.Unavailable, "killed")
	}
	return f.memWatermarkStore.Advance(k, wm)
}

// TestWritesSurviveAServerThatForgetsThem: they are sent again, and end in the same
// files.
func (s *WalE2ESuite) TestWritesSurviveAServerThatForgetsThem() {
	for fail := int64(1); fail <= 4; fail++ {
		store := &failingStore{memWatermarkStore: newMemWatermarkStore()}
		cs, dir := s.newDelegated(nil, utils.WithServerAppContextOption(serverapp.WithWatermarkStore(store)))
		save := func(name, content string) {
			fh, _, st := cs.be.Create(bg(), "d", "tmp", uint32(os.O_RDWR), 0o444)
			s.ok(st)
			s.put(cs, fh, 0, content)
			s.ok(cs.be.Release(bg(), fh))
			s.ok(cs.be.Rename(bg(), "d/tmp", "d/"+name, 0))
		}
		save("one", "1111")
		save("two", "22")
		save("one", "3")
		store.fail.Store(store.calls.Load() + fail)
		s.ok(cs.coord.Fsync(bg()))
		s.Equal("3", s.onServer(dir, "one"))
		s.Equal("22", s.onServer(dir, "two"))
		s.NoFileExists(filepath.Join(dir, "tmp"))
	}
}
