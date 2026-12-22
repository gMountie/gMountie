package torture

import (
	"os"
	"path/filepath"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// TestSizeOfFileRenamedWhileWritten: small writes are acknowledged while still
// buffered on the client. A stat or listing that reaches the server before them
// cached the old size for minutes, also after the close: `mv` off the mount
// then copied a truncated file and deleted the real one.
func (s *TortureSuite) TestSizeOfFileRenamedWhileWritten() {
	for _, policy := range []string{serverconfig.DelegationPolicyOff, serverconfig.DelegationPolicyExclusive, serverconfig.DelegationPolicySubtree} {
		s.Run(policy, func() {
			e := s.newEnv(policy)
			defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
			dir := filepath.Join(e.first.root, "d")
			s.Require().NoError(os.Mkdir(dir, 0o755))
			looks := map[string]func(p string) int64{
				"stat": func(p string) int64 {
					fi, err := os.Stat(p)
					s.Require().NoError(err)
					return fi.Size()
				},
				"list": func(p string) int64 {
					entries, err := os.ReadDir(filepath.Dir(p))
					s.Require().NoError(err)
					for _, d := range entries {
						if d.Name() == filepath.Base(p) {
							fi, err := d.Info()
							s.Require().NoError(err)
							return fi.Size()
						}
					}
					return -1
				},
			}
			for name, size := range looks {
				from, to := filepath.Join(dir, name+".tmp"), filepath.Join(dir, name)
				// A file the server already has: its handle is a real one also
				// with the write cache on (a new file's is not).
				s.Require().NoError(os.WriteFile(from, nil, 0o644))
				fd, err := os.Open(from)
				s.Require().NoError(err)
				s.Require().NoError(fd.Sync())
				s.Require().NoError(fd.Close())
				f, err := os.OpenFile(from, os.O_WRONLY, 0)
				s.Require().NoError(err)
				_, err = f.WriteString("0123456789")
				s.Require().NoError(err)
				s.Require().NoError(os.Rename(from, to))
				s.Equal(int64(10), size(to), "%s while open", name)
				_, err = f.WriteString("0123456789")
				s.Require().NoError(err)
				s.Require().NoError(f.Close())
				s.Equal(int64(20), size(to), "%s after close", name)
				got, err := os.ReadFile(to)
				s.Require().NoError(err)
				s.Len(got, 20, name)
			}
		})
	}
}
