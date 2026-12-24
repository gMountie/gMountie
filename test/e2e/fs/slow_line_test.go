package fs

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
	"golang.org/x/sync/errgroup"
)

// SlowLineSuite: a line that is slow but works must not cause I/O errors. The
// time limits are far below what the files need on it.
type SlowLineSuite struct {
	suite.Suite
	ctx    *utils.AppTestingContext
	volume *utils.TestVolume
}

func (s *SlowLineSuite) SetupTest() {
	ctx, err := utils.NewAppTestingContext(
		utils.WithProxy(),
		utils.WithBasicAuth("test", "test"),
		utils.WithRandomTestVolume(false),
		utils.WithRPCTimeouts(10*time.Second, time.Second),
		utils.WithRetryWindow(2*time.Second),
	)
	s.Require().NoError(err)
	s.ctx = ctx
	s.T().Cleanup(func() { _ = ctx.Close() })
	s.Require().NoError(ctx.Start())
	s.volume = ctx.GetVolumes()[0]
}

func (s *SlowLineSuite) content(size int) []byte {
	b := make([]byte, size)
	_, _ = rand.Read(b)
	return b
}

func (s *SlowLineSuite) TestParallelReads() {
	want := s.content(10 << 20)
	names := []string{"a", "b"}
	for _, n := range names {
		s.Require().NoError(os.WriteFile(filepath.Join(s.volume.GetSrcPath(), n), want, 0o600))
	}
	s.Require().NoError(s.ctx.MountVolumeErr(s.volume))
	s.ctx.Proxy().Limit(3 << 20)
	var g errgroup.Group
	for _, n := range names {
		g.Go(func() error {
			got, err := os.ReadFile(filepath.Join(s.volume.GetMountPath(), n))
			if err == nil {
				s.True(bytes.Equal(want, got), "content of %s", n)
			}
			return err
		})
	}
	s.NoError(g.Wait())
}

func (s *SlowLineSuite) TestParallelWrites() {
	want := s.content(4 << 20)
	names := []string{"a", "b", "c", "d"}
	s.Require().NoError(s.ctx.MountVolumeErr(s.volume))
	s.ctx.Proxy().Limit(1 << 20)
	var g errgroup.Group
	for _, n := range names {
		g.Go(func() error { return os.WriteFile(filepath.Join(s.volume.GetMountPath(), n), want, 0o600) })
	}
	s.Require().NoError(g.Wait())
	for _, n := range names {
		got, err := os.ReadFile(filepath.Join(s.volume.GetSrcPath(), n))
		s.Require().NoError(err)
		s.True(bytes.Equal(want, got), "content of %s", n)
	}
}

// TestOtherClientsChangesAfterADrop: right after a connection drop, before the
// push stream is back, a client must see what another one just wrote. Serving
// what it had cached lost updates made under a file lock.
func (s *SlowLineSuite) TestOtherClientsChangesAfterADrop() {
	s.Require().NoError(s.ctx.MountVolumeErr(s.volume))
	other, err := s.ctx.NewSiblingClientDirect(nil)
	s.Require().NoError(err)
	defer func() { _ = other.Close() }()
	v := utils.NewTestVolumeWithExistingSrc(s.T(), s.volume.Name, s.volume.GetSrcPath())
	s.Require().NoError(other.SingleVolumeMounter.Mount(s.volume.Name, v.GetMountPath()))
	defer func() { _ = other.SingleVolumeMounter.Unmount(s.volume.Name) }()

	mine, theirs := filepath.Join(s.volume.GetMountPath(), "f"), filepath.Join(v.GetMountPath(), "f")
	s.Require().NoError(os.WriteFile(theirs, []byte("start"), 0o600))
	for drop := range 3 {
		s.ctx.Proxy().Sever()
		s.ctx.Proxy().Restore()
		for i := range 20 {
			want := fmt.Sprintf("drop %d write %d", drop, i)
			s.Require().NoError(os.WriteFile(theirs, []byte(want), 0o600))
			got, err := os.ReadFile(mine)
			s.Require().NoError(err)
			s.Require().Equal(want, string(got))
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestSlowLineSuite(t *testing.T) { suite.Run(t, new(SlowLineSuite)) }
