package wal

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	bolt "go.etcd.io/bbolt"
)

// GroupCommitSuite covers BboltLog's group commit: ops are seq-numbered and
// visible at once, but reach the disk in batches.
type GroupCommitSuite struct {
	suite.Suite
	path string
}

func TestGroupCommitSuite(t *testing.T) { suite.Run(t, new(GroupCommitSuite)) }

func (s *GroupCommitSuite) SetupTest() { s.path = filepath.Join(s.T().TempDir(), "wal.db") }

func (s *GroupCommitSuite) open() *BboltLog {
	l, err := Open(s.path)
	s.Require().NoError(err)
	return l
}

// onDisk counts the ops committed to the bbolt file.
func onDisk(l *BboltLog) int {
	n := 0
	_ = l.db.View(func(tx *bolt.Tx) error {
		n = tx.Bucket(bucketOps).Stats().KeyN
		return nil
	})
	return n
}

func (s *GroupCommitSuite) TestBufferedUntilBatchFills() {
	l := s.open()
	defer l.Close()
	l.SetGroupCommit(time.Hour, 3, 1<<20)

	for i := range 2 {
		seq, err := l.Append(Op{Kind: OpMkdir, Path: "d" + string(rune('a'+i))})
		s.Require().NoError(err)
		s.Equal(uint64(i+1), seq, "seqs are assigned at Append")
	}
	s.Zero(onDisk(l), "two ops wait for the batch")
	s.Equal(int64(2), l.PendingOps(), "but are pending already")

	_, err := l.Append(Op{Kind: OpMkdir, Path: "dc"})
	s.Require().NoError(err)
	s.Equal(3, onDisk(l), "a full batch is committed in one transaction")
}

func (s *GroupCommitSuite) TestCommittedAfterDelay() {
	l := s.open()
	defer l.Close()
	l.SetGroupCommit(20*time.Millisecond, 1000, 1<<20)
	_, err := l.Append(Op{Kind: OpMkdir, Path: "a"})
	s.Require().NoError(err)
	s.Eventually(func() bool { return onDisk(l) == 1 }, time.Second, 5*time.Millisecond)
}

func (s *GroupCommitSuite) TestReadsSeeBufferedOps() {
	l := s.open()
	defer l.Close()
	l.SetGroupCommit(time.Hour, 1000, 1<<20)
	for _, p := range []string{"a", "b"} {
		_, err := l.Append(Op{Kind: OpMkdir, Path: p})
		s.Require().NoError(err)
	}
	ops, err := l.Replay(0)
	s.Require().NoError(err)
	s.Len(ops, 2, "a flush reads every op (Replay commits the batch first)")
	ops, err = l.Prefix(2)
	s.Require().NoError(err)
	s.Len(ops, 2)
	s.Require().NoError(l.Truncate(1))
	s.Equal(int64(1), l.PendingOps())
}

func (s *GroupCommitSuite) TestCloseCommitsAndSeqContinues() {
	l := s.open()
	l.SetGroupCommit(time.Hour, 1000, 1<<20)
	for _, p := range []string{"a", "b", "c"} {
		_, err := l.Append(Op{Kind: OpMkdir, Path: p})
		s.Require().NoError(err)
	}
	s.Require().NoError(l.Truncate(3))
	s.Require().NoError(l.Close())

	l = s.open()
	defer l.Close()
	l.SetGroupCommit(time.Hour, 1000, 1<<20)
	seq, err := l.Append(Op{Kind: OpMkdir, Path: "d"})
	s.Require().NoError(err)
	s.Greater(seq, uint64(4), "the seq space continues above a full truncate")
	s.Require().NoError(l.Close())

	l2 := s.open()
	defer l2.Close()
	ops, err := l2.Replay(0)
	s.Require().NoError(err)
	s.Require().Len(ops, 1, "Close committed the buffered op")
	s.Equal("d", ops[0].Path)
}

// A buffered op must own its payload: the caller's buffer (go-fuse reuses
// its request buffers for the next write) can change before the batch
// commits. Aliasing it persisted the NEXT write's bytes — a git clone's
// .git/config came back holding the start of a PNG checked out after it.
func (s *GroupCommitSuite) TestBufferedOpOwnsItsData() {
	l := s.open()
	defer l.Close()
	l.SetGroupCommit(time.Hour, 1000, 1<<20)

	buf := []byte("[core]\n")
	_, err := l.Append(Op{Kind: OpWrite, Path: "config", Data: buf})
	s.Require().NoError(err)
	copy(buf, "\x89PNG\r\n\x1a") // the caller reuses its buffer
	s.Require().NoError(l.Sync())

	ops, err := l.Replay(0)
	s.Require().NoError(err)
	s.Require().Len(ops, 1)
	s.Equal("[core]\n", string(ops[0].Data))
}

// readOnly makes every write to the log's file fail, like a full disk does.
func (s *GroupCommitSuite) readOnly(l *BboltLog) (restore func()) {
	reopen := func(ro bool) {
		s.Require().NoError(l.db.Close())
		db, err := bolt.Open(s.path, 0o600, &bolt.Options{ReadOnly: ro, Timeout: time.Second})
		s.Require().NoError(err)
		l.db = db
	}
	reopen(true)
	return func() { reopen(false) }
}

// TestFullDiskDoesNotStrandOps: an op the disk has no room for was acknowledged,
// so the server must still get it, and once it has, the log is empty.
func (s *GroupCommitSuite) TestFullDiskDoesNotStrandOps() {
	l := s.open()
	defer func() { _ = l.Close() }()
	l.SetGroupCommit(time.Hour, 1000, 1<<20)
	add := func(path string) error {
		_, err := l.Append(Op{Kind: OpWrite, Path: path, Data: []byte("x")})
		return err
	}
	s.Require().NoError(add("on-disk"))
	s.Require().NoError(l.Sync())
	restore := s.readOnly(l)
	s.Require().NoError(add("in-memory"))
	s.Require().Error(l.Sync())
	s.Require().Error(add("refused"), "nothing more is accepted")

	ops, err := l.Prefix(l.LastSeq())
	s.Require().NoError(err)
	s.Require().Len(ops, 2)
	s.Equal("in-memory", ops[1].Path)

	s.Require().Error(l.Truncate(ops[1].Seq), "the disk still has the first one")
	s.Zero(l.PendingOps())
	s.Zero(l.PendingBytes())
	ops, err = l.Replay(0)
	s.Require().NoError(err)
	s.Empty(ops)

	restore()
	s.Require().NoError(add("later"))
	s.Require().NoError(l.Truncate(1))
	s.Equal(1, onDisk(l), "the leftover is cleaned up at the next removal")
}
