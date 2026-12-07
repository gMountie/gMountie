package torture

import (
	"os"
	"path/filepath"
	"syscall"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
)

// TestStatBlocksAfterWrite (#278): du / st_blocks of a just-written file is
// not 0 — it reflects the data written.
func (s *TortureSuite) TestStatBlocksAfterWrite() {
	e := s.newEnv(serverconfig.DelegationPolicyOff)
	defer func() { _ = e.ctx.UnmountVolume(e.ctx.GetVolumes()[0]) }()
	p := filepath.Join(e.first.root, "dense")
	s.Require().NoError(os.WriteFile(p, make([]byte, 4<<20), 0o644))
	var st syscall.Stat_t
	s.Require().NoError(syscall.Stat(p, &st))
	s.GreaterOrEqual(st.Blocks, int64(8192), "st_blocks right after writing 4 MiB")
}
