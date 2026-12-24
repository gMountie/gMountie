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
	s.Contains(out, "No writes of vol are waiting")
	s.Contains(out, "1 write(s) for vol were refused")
	s.Contains(out, "d/f")
	s.Contains(out, "FS_ENOENT")

	// A second server with a volume of the same name: ask which one is meant.
	other := filepath.Join(root, "other_9449", "vol")
	s.Require().NoError(os.MkdirAll(other, 0o700))
	s.Require().NoError(os.WriteFile(filepath.Join(other, wal.LogFile), nil, 0o600))
	_, err = findWriteCache(root, "vol")
	s.Require().ErrorContains(err, "host_9449/vol, other_9449/vol")
	dir, err := findWriteCache(root, "other_9449/vol")
	s.Require().NoError(err)
	s.Equal(other, dir)
	s.Require().NoError(os.RemoveAll(other))

	s.Contains(run("--clear"), "Cleared 1")
	s.Contains(run(), "No refused writes")
}

// leaveWrites makes the cache folder of a mount that ended with writes unsent.
func (s *WalCmdSuite) leaveWrites(root string) (dir string) {
	dir = filepath.Join(root, "host_9449", "vol")
	s.Require().NoError(os.MkdirAll(dir, 0o700))
	l, err := wal.Open(filepath.Join(dir, wal.LogFile))
	s.Require().NoError(err)
	for _, op := range []wal.Op{
		{Kind: wal.OpCreate, Path: "new.tmp"},
		{Kind: wal.OpWrite, Path: "new.tmp", Data: []byte("whole")},
		{Kind: wal.OpRename, Path: "new.tmp", NewPath: "new"},
		{Kind: wal.OpWrite, Path: "old", Data: []byte("tail"), Offset: 3},
	} {
		_, err := l.Append(op)
		s.Require().NoError(err)
	}
	s.Require().NoError(l.Close())
	return dir
}

func (s *WalCmdSuite) TestUnsentWritesAreListedAndRecovered() {
	root := s.T().TempDir()
	s.leaveWrites(root)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		cmd := newWalCmd()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(append(args, "--cache-path", root))
		err := cmd.Execute()
		return out.String(), err
	}
	out, err := run("status", "vol")
	s.Require().NoError(err)
	s.Contains(out, "4 write(s) of vol are waiting")

	to := filepath.Join(s.T().TempDir(), "back")
	out, err = run("recover", "vol", "--to", to)
	s.Require().NoError(err)
	s.Contains(out, "Recovered 1 complete file(s)")
	s.Contains(out, "don't copy them over the originals:\n  old\n")
	got, err := os.ReadFile(filepath.Join(to, "new"))
	s.Require().NoError(err)
	s.Equal("whole", string(got))

	_, err = run("recover", "vol", "--to", to)
	s.Require().ErrorContains(err, "not empty")
	out, err = run("status", "vol")
	s.Require().NoError(err)
	s.Contains(out, "4 write(s)", "recovering changes nothing")
	_, err = run("recover", "other", "--to", filepath.Join(s.T().TempDir(), "x"))
	s.Require().ErrorContains(err, "nothing to recover")
}

// TestUnmountTellsAboutUnsentWrites: exit code 0 means that everything is saved.
func (s *WalCmdSuite) TestUnmountTellsAboutUnsentWrites() {
	var out bytes.Buffer
	s.Require().NoError(unsentWrites(&out, mountState{}))
	dir := s.leaveWrites(s.T().TempDir())
	st := mountState{WAL: &walSummary{Dir: dir}}
	s.Require().ErrorContains(unsentWrites(&out, st), "4 cached write(s) did not reach the server")

	s.Require().NoError(os.Remove(filepath.Join(dir, wal.LogFile)))
	q, err := wal.OpenQuarantine(filepath.Join(dir, wal.QuarantineFile))
	s.Require().NoError(err)
	s.Require().NoError(q.Add([]wal.QuarantinedOp{{Op: wal.Op{Kind: wal.OpWrite, Path: "f"}, Reason: "refused"}}))
	s.Require().ErrorContains(unsentWrites(&out, st), "refused 1 cached write(s) of this mount")
	st.WAL.Quarantined = 1 // it was known already, which changes nothing
	s.Require().ErrorContains(unsentWrites(&out, st), "refused 1 cached write(s) of this mount")
	st.WAL.QuarantinedBefore = 1
	s.Require().NoError(unsentWrites(&out, st))
	s.Contains(out.String(), "refused earlier")
}
