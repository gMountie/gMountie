//go:build linux

package fs

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	clientConfig "go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
)

// AllowOtherSuite: with fuse.allow_other, another local user gets what the
// files' mode bits give others, and no more. It mounts as root and acts as
// nobody, so it runs in CI's test-root job.
type AllowOtherSuite struct {
	suite.Suite
}

func TestAllowOtherSuite(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to act as another user")
	}
	suite.Run(t, new(AllowOtherSuite))
}

// asNobody runs script with the file as $1, as another user.
func (s *AllowOtherSuite) asNobody(script, path string) (string, error) {
	cmd := exec.Command("sh", "-c", script, "sh", path)
	cmd.Dir = "/"
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (s *AllowOtherSuite) mount(allow bool) string {
	app, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithSquashVolume(65500, 65500),
		utils.WithFUSE(func(c *clientConfig.FUSEConfig) { c.AllowOther = allow }),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = app.Close() })
	s.Require().NoError(app.Start())
	v := app.GetVolumes()[0]
	// The harness makes its directories 0700: only the mount may keep nobody out.
	s.Require().NoError(os.Chmod(v.GetSrcPath(), 0o755))
	s.Require().NoError(os.Chmod(filepath.Dir(v.GetMountPath()), 0o755))
	s.Require().NoError(app.MountVolumeErr(v))
	s.T().Cleanup(func() { _ = app.UnmountVolume(v) })
	dir := v.GetMountPath()
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "public"), []byte("hello"), 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(dir, "private"), []byte("secret"), 0o600))
	return dir
}

func (s *AllowOtherSuite) TestOthersGetWhatTheModeAllows() {
	dir := s.mount(true)
	out, err := s.asNobody(`cat "$1"`, filepath.Join(dir, "public"))
	s.Require().NoError(err, out)
	s.Equal("hello", out)

	_, err = s.asNobody(`cat "$1"`, filepath.Join(dir, "private"))
	s.Require().Error(err, "0600 is for the owner")
	_, err = s.asNobody(`echo x >> "$1"`, filepath.Join(dir, "public"))
	s.Require().Error(err, "0644 is read-only for others")
	_, err = s.asNobody(`rm -f "$1"`, filepath.Join(dir, "public"))
	s.Require().Error(err, "the directory is not writable for others")

	got, err := os.ReadFile(filepath.Join(dir, "public"))
	s.Require().NoError(err)
	s.Equal("hello", string(got))
}

func (s *AllowOtherSuite) TestOffKeepsOthersOut() {
	dir := s.mount(false)
	_, err := s.asNobody(`cat "$1"`, filepath.Join(dir, "public"))
	s.Require().Error(err)
}
