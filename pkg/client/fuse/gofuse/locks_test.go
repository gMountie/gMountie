package gofuse

import (
	"context"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/suite"
)

// recordingRaw records the fh each lock op reached and every unlock.
type recordingRaw struct {
	fuse.RawFileSystem
	lockFhs []uint64
	unlocks []fuse.LkIn
	flushes int
}

func (r *recordingRaw) SetLk(_ context.Context, in *fuse.LkIn) syscall.Errno {
	if in.Lk.Typ == syscall.F_UNLCK {
		r.unlocks = append(r.unlocks, *in)
	}
	r.lockFhs = append(r.lockFhs, in.Fh)
	return fuse.OK
}

func (r *recordingRaw) SetLkw(c context.Context, in *fuse.LkIn) syscall.Errno { return r.SetLk(c, in) }

func (r *recordingRaw) GetLk(_ context.Context, in *fuse.LkIn, _ *fuse.LkOut) syscall.Errno {
	r.lockFhs = append(r.lockFhs, in.Fh)
	return fuse.OK
}

func (r *recordingRaw) Flush(context.Context, *fuse.FlushIn) syscall.Errno {
	r.flushes++
	return fuse.OK
}

func (r *recordingRaw) Release(context.Context, *fuse.ReleaseIn) {}

type LockRouterSuite struct {
	suite.Suite
	raw    *recordingRaw
	router fuse.RawFileSystem
}

func TestLockRouterSuite(t *testing.T) { suite.Run(t, new(LockRouterSuite)) }

func (s *LockRouterSuite) SetupTest() {
	s.raw = &recordingRaw{RawFileSystem: fuse.NewDefaultRawFileSystem()}
	s.router = WithPOSIXLockOwners(s.raw)
}

func lk(node, fh, owner uint64, typ uint32) *fuse.LkIn {
	in := &fuse.LkIn{Fh: fh, Owner: owner, Lk: fuse.FileLock{Typ: typ, End: 10}}
	in.NodeId = node
	return in
}

func (s *LockRouterSuite) flush(node, fh, owner uint64) {
	in := &fuse.FlushIn{Fh: fh, LockOwner: owner}
	in.NodeId = node
	s.raw.flushes = 0
	s.Equal(fuse.OK, s.router.Flush(context.Background(), in))
	s.Equal(1, s.raw.flushes, "the data flush always runs")
}

func (s *LockRouterSuite) TestOwnerLocksGoThroughItsFirstFd() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_WRLCK))
	s.router.SetLk(context.Background(), lk(1, 11, 7, syscall.F_RDLCK))
	s.router.SetLkw(context.Background(), lk(1, 12, 7, syscall.F_UNLCK))
	var out fuse.LkOut
	s.router.GetLk(context.Background(), lk(1, 11, 7, syscall.F_WRLCK), &out)
	s.Equal([]uint64{10, 10, 10, 10}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestOwnersAndInodesAreSeparate() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_WRLCK))
	s.router.SetLk(context.Background(), lk(1, 11, 8, syscall.F_WRLCK)) // another owner
	s.router.SetLk(context.Background(), lk(2, 12, 7, syscall.F_WRLCK)) // another inode
	s.Equal([]uint64{10, 11, 12}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestUnlockAloneClaimsNothing() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_UNLCK))
	s.router.SetLk(context.Background(), lk(1, 11, 7, syscall.F_WRLCK))
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestFlockBypassesRouting() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_WRLCK))
	fl := lk(1, 11, 7, syscall.F_WRLCK)
	fl.LkFlags = fuse.FUSE_LK_FLOCK
	s.router.SetLk(context.Background(), fl)
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestCloseOfAnyFdUnlocksOwnerOnce() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_WRLCK))
	s.flush(1, 11, 8) // other owner closing: its locks only
	s.Empty(s.raw.unlocks)
	s.flush(1, 11, 7)
	s.Require().Len(s.raw.unlocks, 1)
	u := s.raw.unlocks[0]
	s.Equal(uint64(10), u.Fh, "unlock goes through the carrier")
	s.Equal(uint64(7), u.Owner)
	s.Equal(uint64(0), u.Lk.Start)
	s.Equal(^uint64(0), u.Lk.End, "whole file")
	s.flush(1, 10, 7) // nothing left to drop: no extra RPC
	s.Len(s.raw.unlocks, 1)
}

func (s *LockRouterSuite) TestReleaseForgetsCarrier() {
	s.router.SetLk(context.Background(), lk(1, 10, 7, syscall.F_WRLCK))
	rel := &fuse.ReleaseIn{Fh: 10}
	rel.NodeId = 1
	s.router.Release(context.Background(), rel)
	s.router.SetLk(context.Background(), lk(1, 11, 7, syscall.F_WRLCK)) // fh 10 may be reused elsewhere now
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
	s.flush(1, 11, 7)
	s.Require().Len(s.raw.unlocks, 1)
	s.Equal(uint64(11), s.raw.unlocks[0].Fh)
}
