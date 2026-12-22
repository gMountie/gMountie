//go:build linux || darwin

package commands

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
)

type WalCmdSuite struct{ suite.Suite }

func TestWalCmdSuite(t *testing.T) { suite.Run(t, new(WalCmdSuite)) }

func (s *WalCmdSuite) TestStatusListsAndClearsQuarantine() {
	root := s.T().TempDir()
	s.Require().NoError(os.MkdirAll(filepath.Join(root, "host_9449", "vol"), 0o700))
	q, err := wal.OpenQuarantine(filepath.Join(root, "host_9449", "vol", wal.QuarantineFile))
	s.Require().NoError(err)
	s.Require().NoError(q.Add([]wal.QuarantinedOp{{
		Op:     wal.Op{Seq: 3, Kind: wal.OpWrite, Path: "d/f", Data: []byte("hello")},
		Reason: "refused", FsError: "FS_ENOENT", At: time.Unix(0, 0),
	}}))

	run := func(args ...string) string {
		var out bytes.Buffer
		cmd := newWalCmd()
		cmd.SetOut(&out)
		cmd.SetArgs(append([]string{"status", "vol", "--cache-path", root}, args...))
		s.Require().NoError(cmd.Execute())
		return out.String()
	}
	out := run()
	s.Contains(out, "1 write(s) for vol were not applied")
	s.Contains(out, "write")
	s.Contains(out, "d/f")
	s.Contains(out, "FS_ENOENT")

	// A second server with a volume of the same name: ask which one is meant.
	other := filepath.Join(root, "other_9449", "vol")
	s.Require().NoError(os.MkdirAll(other, 0o700))
	s.Require().NoError(os.WriteFile(filepath.Join(other, wal.QuarantineFile), nil, 0o600))
	_, err = findQuarantine(root, "vol")
	s.Require().ErrorContains(err, "host_9449/vol, other_9449/vol")
	path, err := findQuarantine(root, "other_9449/vol")
	s.Require().NoError(err)
	s.Equal(filepath.Join(other, wal.QuarantineFile), path)
	s.Require().NoError(os.RemoveAll(other))

	s.Contains(run("--clear"), "Cleared 1")
	s.Contains(run(), "No quarantined writes")
}
