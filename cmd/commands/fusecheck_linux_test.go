package commands

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"
)

type FuseCheckSuite struct{ suite.Suite }

func (s *FuseCheckSuite) TestMissingDevice() {
	old := fuseDevice
	defer func() { fuseDevice = old }()
	fuseDevice = filepath.Join(s.T().TempDir(), "fuse")
	s.ErrorContains(checkFUSE(), "--device /dev/fuse")
}

func (s *FuseCheckSuite) TestMissingHelper() {
	old := fuseDevice
	defer func() { fuseDevice = old }()
	fuseDevice = s.T().TempDir() // exists
	s.T().Setenv("PATH", s.T().TempDir())
	if os.Geteuid() == 0 {
		s.NoError(checkFUSE())
		return
	}
	s.ErrorContains(checkFUSE(), "apt install fuse3")
}

func TestFuseCheckSuite(t *testing.T) { suite.Run(t, new(FuseCheckSuite)) }
