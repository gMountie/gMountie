package torture

import (
	"os"
	"path/filepath"
	"runtime"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// TestHugeTruncateExtendUnderWriteCaching (#276): `truncate -s 100G` and a
// far-offset write on a deferred file must not materialise the file in client
// memory (it OOM-killed the client). Size and reads are right on the mount,
// and the server has the sparse file after flush.
func (s *TortureSuite) TestHugeTruncateExtendUnderWriteCaching() {
	e := s.newEnv(serverconfig.DelegationPolicyExclusive)
	dir := s.deferredDir(e)
	p := filepath.Join(dir, "disk.img")
	const size = 100 << 30

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	s.Require().NoError(os.WriteFile(p, []byte("head"), 0o644))
	s.Require().NoError(os.Truncate(p, size))
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	s.Require().NoError(err)
	_, err = f.WriteAt([]byte("far"), 50<<30)
	s.Require().NoError(err)
	buf := make([]byte, 8)
	_, err = f.ReadAt(buf, 50<<30)
	s.Require().NoError(err)
	s.Equal([]byte("far\x00\x00\x00\x00\x00"), buf)
	n, _ := f.ReadAt(buf, size-4)
	s.Equal(4, n, "short read at EOF")
	s.Equal(make([]byte, 4), buf[:4])
	s.Require().NoError(f.Close())
	runtime.ReadMemStats(&after)
	s.Less(int64(after.HeapAlloc)-int64(before.HeapAlloc), int64(256<<20), "client heap must not grow with the extended size")

	st, err := os.Stat(p)
	s.Require().NoError(err)
	s.Equal(int64(size), st.Size())

	s.Require().NoError(e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]))
	ss, err := os.Stat(filepath.Join(e.src, filepath.Base(dir), "disk.img"))
	s.Require().NoError(err)
	s.Equal(int64(size), ss.Size(), "server size after flush")
	g, err := os.Open(filepath.Join(e.src, filepath.Base(dir), "disk.img"))
	s.Require().NoError(err)
	defer g.Close()
	_, _ = g.ReadAt(buf[:3], 50<<30)
	s.Equal([]byte("far"), buf[:3])
}
