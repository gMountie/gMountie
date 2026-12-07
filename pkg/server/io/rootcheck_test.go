package io

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"
)

// RootCheckSuite (#269): the volume FS pins its root by fd. If the directory
// at the configured path is deleted or replaced, the pinned fd no longer is
// the volume the operator sees — CheckRoot must say so (readiness uses it).
type RootCheckSuite struct {
	suite.Suite
	root string
	fs   *ConfinedLoopbackFileSystem
}

func TestRootCheckSuite(t *testing.T) { suite.Run(t, new(RootCheckSuite)) }

func (s *RootCheckSuite) SetupTest() {
	s.root = filepath.Join(s.T().TempDir(), "vol")
	s.Require().NoError(os.Mkdir(s.root, 0o755))
	fs, err := NewConfinedLoopbackFileSystem(s.root)
	s.Require().NoError(err)
	s.fs = fs
}

func (s *RootCheckSuite) TestIntactRootIsFine() {
	s.NoError(s.fs.CheckRoot())
}

func (s *RootCheckSuite) TestDeletedAndRecreatedRootIsReported() {
	s.Require().NoError(os.RemoveAll(s.root))
	s.Require().NoError(os.Mkdir(s.root, 0o755))
	s.Error(s.fs.CheckRoot(), "a recreated directory is not the pinned root")
}

func (s *RootCheckSuite) TestDeletedRootIsReported() {
	s.Require().NoError(os.RemoveAll(s.root))
	s.Error(s.fs.CheckRoot())
}

func (s *RootCheckSuite) TestRootSwappedForSymlinkIsReported() {
	other := filepath.Join(s.T().TempDir(), "other")
	s.Require().NoError(os.Mkdir(other, 0o755))
	s.Require().NoError(os.Rename(s.root, s.root+".old"))
	s.Require().NoError(os.Symlink(other, s.root))
	s.Error(s.fs.CheckRoot(), "the path now points somewhere else")
}
