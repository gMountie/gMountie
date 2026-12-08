package server

import (
	"os"
	"path/filepath"

	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/pkg/server/io"
	"go.gmountie.dev/gmountie/pkg/server/service"
	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

// stubVolumes serves one volume's filesystem; the rest of the interface is
// unused by volumeRootCheck.
type stubVolumes struct {
	service.VolumeService
	fs vfs.FileSystem
}

func (s stubVolumes) GetVolumeFileSystem(string) (vfs.FileSystem, error) { return s.fs, nil }

// TestVolumeRootCheck (#269): readiness reports a volume whose root directory
// was replaced after startup.
func (s *ServerAppTestSuite) TestVolumeRootCheck() {
	root := filepath.Join(s.T().TempDir(), "vol")
	s.Require().NoError(os.Mkdir(root, 0o755))
	fs, err := io.NewLocalFilesystem(root)
	s.Require().NoError(err)
	cfg := &config.Config{Volumes: []*config.VolumeConfig{{Name: "v", Path: root}}}
	check := volumeRootCheck(cfg, &AppContext{VolumeService: stubVolumes{fs: fs}})

	s.NoError(check())
	s.Require().NoError(os.RemoveAll(root))
	s.Require().NoError(os.Mkdir(root, 0o755))
	s.Error(check(), "recreated root must fail readiness")
}
