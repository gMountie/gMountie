package fs

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
	"golang.org/x/sys/unix"
)

// HardLinkSuite: `ln` through a mount (default client: attr/data cache on).
type HardLinkSuite struct {
	suite.Suite
	ctx *utils.AppTestingContext
	vol *utils.TestVolume
}

func TestHardLinkSuite(t *testing.T) { suite.Run(t, new(HardLinkSuite)) }

func (s *HardLinkSuite) SetupSuite() {
	ctx, err := utils.NewAppTestingContext(utils.WithBasicAuth("test", "test"), utils.WithRandomTestVolume(true))
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	s.ctx = ctx
	s.T().Cleanup(func() { _ = ctx.Close() })
	s.vol = ctx.GetVolumes()[0]
	s.Require().NoError(ctx.MountVolumeErr(s.vol))
}

func stat(t *testing.T, p string) unix.Stat_t {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(p, &st); err != nil {
		t.Fatalf("stat %s: %v", p, err)
	}
	return st
}

func (s *HardLinkSuite) TestLinkSharesTheFile() {
	m := s.vol.GetMountPath()
	a, b := filepath.Join(m, "la"), filepath.Join(m, "lb")
	s.Require().NoError(os.WriteFile(a, []byte("one"), 0o644))
	s.Require().NoError(os.Link(a, b))

	sa, sb := stat(s.T(), a), stat(s.T(), b)
	s.Equal(sa.Ino, sb.Ino, "one file, two names")
	s.Equal(uint64(2), sa.Nlink)

	// Changes through one name show through the other at once — no stale
	// cached attrs or data under the other name.
	s.Require().NoError(os.WriteFile(b, []byte("longer"), 0o644))
	got, err := os.ReadFile(a)
	s.Require().NoError(err)
	s.Equal("longer", string(got))
	s.Equal(int64(6), stat(s.T(), a).Size)
	s.Require().NoError(os.Chmod(a, 0o600))
	s.Equal(uint32(0o600), stat(s.T(), b).Mode&0o777)

	// The server holds one file with two names.
	srv := stat(s.T(), filepath.Join(s.vol.GetSrcPath(), "la"))
	s.Equal(srv.Ino, stat(s.T(), filepath.Join(s.vol.GetSrcPath(), "lb")).Ino)

	// Unlinking one name leaves the other, now with one link.
	s.Require().NoError(os.Remove(a))
	s.Equal(uint64(1), stat(s.T(), b).Nlink)
	got, err = os.ReadFile(b)
	s.Require().NoError(err)
	s.Equal("longer", string(got))
}

func (s *HardLinkSuite) TestLinkErrors() {
	m := s.vol.GetMountPath()
	s.Require().NoError(os.Mkdir(filepath.Join(m, "ldir"), 0o755))
	err := os.Link(filepath.Join(m, "ldir"), filepath.Join(m, "ldir2"))
	s.Require().ErrorIs(err, syscall.EPERM, "directories can't be linked")

	s.Require().NoError(os.WriteFile(filepath.Join(m, "le1"), nil, 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(m, "le2"), nil, 0o644))
	s.ErrorIs(os.Link(filepath.Join(m, "le1"), filepath.Join(m, "le2")), syscall.EEXIST)
}
