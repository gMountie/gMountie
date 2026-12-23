package api

import (
	"os"
	"testing"

	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
)

type MountErrorSuite struct{ suite.Suite }

func TestMountErrorSuite(t *testing.T) { suite.Run(t, new(MountErrorSuite)) }

// TestFolderTheServerMayNotOpen: "permission denied" at a mount sounds like a
// problem on the client's machine, so the message names the server's folder.
func (s *MountErrorSuite) TestFolderTheServerMayNotOpen() {
	if os.Geteuid() == 0 {
		s.T().Skip("root may open every folder")
	}
	app, err := utils.NewAppTestingContext(utils.WithBasicAuth("test", "test"), utils.WithSquashVolume(uint32(os.Getuid()), uint32(os.Getgid())))
	s.Require().NoError(err)
	defer func() { _ = app.Close() }()
	s.Require().NoError(app.Start())
	v := app.GetVolumes()[0]
	s.Require().NoError(os.Chmod(v.GetSrcPath(), 0))
	defer func() { _ = os.Chmod(v.GetSrcPath(), 0o755) }()

	s.Require().ErrorContains(app.MountVolumeErr(v), "the server may not open the folder of volume")
}
