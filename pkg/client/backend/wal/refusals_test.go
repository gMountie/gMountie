package wal

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/memfs"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// RefusalSuite drives the layer against a server that has no room for data:
// creates and renames work, writes get ENOSPC.
type RefusalSuite struct {
	suite.Suite
	fs    backend.FileSystemBackend
	coord *Coordinator
	layer backend.FileSystemBackend
}

func TestRefusalSuite(t *testing.T) { suite.Run(t, new(RefusalSuite)) }

func (s *RefusalSuite) SetupTest() {
	mgr := delegation.NewManager(noopInvalidator{})
	mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	q, err := OpenQuarantine(filepath.Join(s.T().TempDir(), QuarantineFile))
	s.Require().NoError(err)
	s.fs = memfs.New()
	s.coord = NewCoordinator(mgr, openTestLog(s.T()), NewOverlay(), WithQuarantine(q),
		WithApplyFactory(func(context.Context) (proto.RpcFs_ApplyClient, error) {
			st := &fakeApplyStream{}
			st.onClose = func() *proto.ApplyAck { return s.apply(st.sent) }
			return st, nil
		}))
	s.layer = NewLayer(s.fs, mgr, s.coord)
}

func (s *RefusalSuite) apply(ops []*proto.WalOp) *proto.ApplyAck {
	ack := &proto.ApplyAck{}
	for _, op := range ops {
		if op.GetWrite() != nil {
			ack.FailedSeq, ack.Fserr = op.Seq, proto.FsError_FS_ENOSPC
			return ack
		}
		if c := op.GetCreate(); c != nil {
			_, _, st := s.fs.Create(context.Background(), "", c.Path, 0, 0o100644)
			s.Equal(proto.FsError_FS_OK, st)
		}
		ack.Watermark = op.Seq
	}
	return ack
}

func (s *RefusalSuite) write(name string) backend.FileHandle {
	fh, _, st := s.layer.Create(context.Background(), "", name, 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, st = s.layer.Write(context.Background(), fh, 0, []byte("data"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	return fh
}

func (s *RefusalSuite) TestFsyncReportsARefusedWriteOnce() {
	ctx := context.Background()
	a, b := s.write("a"), s.write("b")
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.Fsync(ctx, a, 0))
	s.Equal(proto.FsError_FS_OK, s.layer.Fsync(ctx, a, 0))
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.Fsync(ctx, b, 0), "every file has its own error")
}

func (s *RefusalSuite) TestCloseReportsWhatAFlushFound() {
	ctx := context.Background()
	fh := s.write("a")
	s.Require().NoError(s.coord.Flush(ctx, s.coord.log.LastSeq())) // in the background
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.Flush(ctx, fh))
	s.Equal(proto.FsError_FS_OK, s.layer.Flush(ctx, fh))
}

func (s *RefusalSuite) TestDirectoryFsyncLeavesTheErrorForTheFile() {
	ctx := context.Background()
	fh := s.write("a")
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.FsyncPath(ctx, "", false))
	s.Equal(proto.FsError_FS_OK, s.layer.FsyncPath(ctx, "", false))
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.Fsync(ctx, fh, 0))
}

// TestABrokenFileDoesNotReplaceAGoodOne: mv of a file whose content was refused.
func (s *RefusalSuite) TestABrokenFileDoesNotReplaceAGoodOne() {
	ctx := context.Background()
	_, _, st := s.fs.Create(ctx, "", "good", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	want, st := s.fs.Stat(ctx, "good")
	s.Require().Equal(proto.FsError_FS_OK, st)

	s.write("new")
	s.Require().NoError(s.coord.Flush(ctx, s.coord.log.LastSeq()))
	s.Equal(proto.FsError_FS_ENOSPC, s.layer.Rename(ctx, "new", "good", 0))
	got, st := s.fs.Stat(ctx, "good")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(want.Ino, got.Ino)
}

func (s *RefusalSuite) TestDeletedFileTakesItsErrorAlong() {
	ctx := context.Background()
	s.write("a")
	s.Require().NoError(s.coord.Flush(ctx, s.coord.log.LastSeq()))
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(ctx, "a"))
	fh, _, st := s.layer.Create(ctx, "", "a", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(proto.FsError_FS_OK, s.layer.Flush(ctx, fh))
}

// lockFS records which handles locks are taken on, and which are closed.
type lockFS struct {
	backend.FileSystemBackend
	locked, released []backend.FileHandle
}

func (f *lockFS) SetLk(ctx context.Context, fh backend.FileHandle, owner uint64, lk *backend.FileLock, flags uint32) proto.FsError {
	f.locked = append(f.locked, fh)
	return f.FileSystemBackend.SetLk(ctx, fh, owner, lk, flags)
}

func (f *lockFS) Release(ctx context.Context, fh backend.FileHandle) proto.FsError {
	f.released = append(f.released, fh)
	return f.FileSystemBackend.Release(ctx, fh)
}

// TestLocksOfANewFileAreOnOneServerHandle, which lives as long as the file is
// open: the server drops a lock when the handle it was taken on is closed.
func (s *RefusalSuite) TestLocksOfANewFileAreOnOneServerHandle() {
	ctx := context.Background()
	inner := &lockFS{FileSystemBackend: s.fs}
	s.layer.(*Layer).Inner = inner
	fh, _, st := s.layer.Create(ctx, "", "db", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().NotNil(asSynthetic(fh))

	for range 2 {
		s.Require().Equal(proto.FsError_FS_OK, s.layer.SetLk(ctx, fh, 1, &backend.FileLock{}, 0))
	}
	s.Require().Len(inner.locked, 2)
	s.Same(inner.locked[0], inner.locked[1])
	s.Nil(asSynthetic(inner.locked[0]))
	s.NotContains(inner.released, inner.locked[0])
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(ctx, fh))
	s.Contains(inner.released, inner.locked[0])
}

// TestARefusalIsFoundByFile: the file has lost its name since the write.
func (s *RefusalSuite) TestARefusalIsFoundByFile() {
	file := backend.FileID{Ino: 5, Gen: 1}
	live := backend.NewLivePath("a").Of(file)
	s.Require().NoError(s.coord.RecordOp(Op{Kind: OpWrite, Path: "a", File: file, Data: []byte("data")}))
	s.True(s.coord.log.PendingFor(file))
	s.False(s.coord.log.PendingFor(backend.FileID{Ino: 6, Gen: 1}))
	live.RelocateDetached("b")
	ctx := context.Background()
	s.Equal(proto.FsError_FS_ENOSPC, s.coord.BeforeWire(ctx, live))
	s.False(s.coord.log.PendingFor(file))
	s.Equal(proto.FsError_FS_OK, s.coord.BeforeWire(ctx, live), "told once")
}
