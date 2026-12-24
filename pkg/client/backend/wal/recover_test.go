package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/client/backend"
)

type RecoverSuite struct{ suite.Suite }

func TestRecoverSuite(t *testing.T) { suite.Run(t, new(RecoverSuite)) }

func (s *RecoverSuite) TestReplaysInOrder() {
	dir := s.T().TempDir()
	res, err := Recover([]Op{
		{Seq: 5, Kind: OpRename, Path: "d", NewPath: "e"},
		{Seq: 1, Kind: OpMkdir, Path: "d", Mode: 0},
		{Seq: 2, Kind: OpCreate, Path: "d/f"},
		{Seq: 3, Kind: OpWrite, Path: "d/f", Data: []byte("123456")},
		{Seq: 4, Kind: OpWrite, Path: "d/old", Data: []byte("x"), Offset: 2},
		{Seq: 6, Kind: OpSetAttr, Path: "e/f", Valid: backend.FATTR_SIZE | backend.FATTR_MODE, Size: 3, Mode: 0o440},
		{Seq: 7, Kind: OpUnlink, Path: "only-on-server"},
		{Seq: 8, Kind: OpSetXAttr, Path: "e/f", XattrName: "user.a"},
	}, dir)
	s.Require().NoError(err)
	s.Equal([]string{"e/f"}, res.Files)
	s.Equal([]string{"e/old"}, res.Partial)
	s.Len(res.Skipped, 2)
	got, err := os.ReadFile(filepath.Join(dir, "e", "f"))
	s.Require().NoError(err)
	s.Equal("123", string(got))
}

// TestStaysInItsFolder: a link in the volume can point anywhere on this machine.
func (s *RecoverSuite) TestStaysInItsFolder() {
	outside := s.T().TempDir()
	for _, path := range []string{"link/f", "../f"} {
		_, err := Recover([]Op{
			{Seq: 1, Kind: OpSymlink, Path: "link", Data: []byte(outside)},
			{Seq: 2, Kind: OpWrite, Path: path, Data: []byte("x")},
		}, s.T().TempDir())
		s.Require().Error(err)
	}
	entries, err := os.ReadDir(outside)
	s.Require().NoError(err)
	s.Empty(entries)
}

func (s *RecoverSuite) TestReadPendingLeavesARunningMountAlone() {
	path := filepath.Join(s.T().TempDir(), LogFile)
	ops, err := ReadPending(path)
	s.Require().NoError(err)
	s.Empty(ops)
	l, err := Open(path)
	s.Require().NoError(err)
	_, err = ReadPending(path)
	s.Require().ErrorIs(err, ErrLogInUse)
	_, err = l.Append(Op{Kind: OpMkdir, Path: "d"})
	s.Require().NoError(err)
	s.Require().NoError(l.Close())
	ops, err = ReadPending(path)
	s.Require().NoError(err)
	s.Len(ops, 1)
}

// TestEmptiedFileIsComplete: "echo x > f" empties the server's file first, so
// nothing of it is missing.
func (s *RecoverSuite) TestEmptiedFileIsComplete() {
	res, err := Recover([]Op{
		{Seq: 1, Kind: OpSetAttr, Path: "f", Valid: backend.FATTR_SIZE},
		{Seq: 2, Kind: OpWrite, Path: "f", Data: []byte("x")},
		{Seq: 3, Kind: OpWrite, Path: "g", Data: []byte("tail"), Offset: 4},
		{Seq: 4, Kind: OpSetAttr, Path: "g", Valid: backend.FATTR_SIZE, Size: 6},
	}, s.T().TempDir())
	s.Require().NoError(err)
	s.Equal([]string{"f"}, res.Files)
	s.Equal([]string{"g"}, res.Partial)
	s.Empty(res.Skipped)
}
