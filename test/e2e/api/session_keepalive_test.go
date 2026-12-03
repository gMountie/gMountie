package api

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
)

// SessionKeepaliveE2ESuite: a real mount whose Keepalive stream stays attached
// must outlive the session grace period. The server now arms the grace reaper
// at session Create and only an ATTACHED Keepalive cancels it — if the client
// failed to attach (or the attach/detach accounting were wrong) the session
// would be reaped while idle and its open fds would turn stale (ESTALE: same
// server boot epoch, so no transparent reclaim).
type SessionKeepaliveE2ESuite struct{ suite.Suite }

func (s *SessionKeepaliveE2ESuite) TestIdleMountSurvivesGracePeriod() {
	const grace = time.Second
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithRandomTestVolume(false),
		utils.WithSessionGracePeriod(grace),
	)
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	defer ctx.Close() //nolint:errcheck
	vol := ctx.GetVolumes()[0]
	s.Require().NoError(os.WriteFile(filepath.Join(vol.GetSrcPath(), "idle.txt"), []byte("still here"), 0o644))
	s.Require().NoError(ctx.MountVolumeErr(vol))

	f, err := os.Open(filepath.Join(vol.GetMountPath(), "idle.txt"))
	s.Require().NoError(err)
	defer f.Close() //nolint:errcheck

	time.Sleep(3 * grace) // idle well past the grace period

	got, err := io.ReadAll(f)
	s.Require().NoError(err, "an fd held by an attached mount must survive the grace period")
	s.Equal("still here", string(got))
}

func TestSessionKeepaliveE2ESuite(t *testing.T) {
	suite.Run(t, new(SessionKeepaliveE2ESuite))
}
