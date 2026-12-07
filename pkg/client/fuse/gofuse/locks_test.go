package gofuse

import (
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/suite"
)

// recordingRaw records the fh each lock op reached and every unlock.
type recordingRaw struct {
	fuse.RawFileSystem
	lockFhs []uint64
	unlocks []fuse.LkIn
	flushes int
}

func (r *recordingRaw) SetLk(_ <-chan struct{}, in *fuse.LkIn) fuse.Status {
	if in.Lk.Typ == syscall.F_UNLCK {
		r.unlocks = append(r.unlocks, *in)
	}
	r.lockFhs = append(r.lockFhs, in.Fh)
	return fuse.OK
}

func (r *recordingRaw) SetLkw(c <-chan struct{}, in *fuse.LkIn) fuse.Status { return r.SetLk(c, in) }

func (r *recordingRaw) GetLk(_ <-chan struct{}, in *fuse.LkIn, _ *fuse.LkOut) fuse.Status {
	r.lockFhs = append(r.lockFhs, in.Fh)
	return fuse.OK
}

func (r *recordingRaw) Flush(<-chan struct{}, *fuse.FlushIn) fuse.Status {
	r.flushes++
	return fuse.OK
}

func (r *recordingRaw) Release(<-chan struct{}, *fuse.ReleaseIn) {}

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
	s.Equal(fuse.OK, s.router.Flush(nil, in))
	s.Equal(1, s.raw.flushes, "the data flush always runs")
}

func (s *LockRouterSuite) TestOwnerLocksGoThroughItsFirstFd() {
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_WRLCK))
	s.router.SetLk(nil, lk(1, 11, 7, syscall.F_RDLCK))
	s.router.SetLkw(nil, lk(1, 12, 7, syscall.F_UNLCK))
	var out fuse.LkOut
	s.router.GetLk(nil, lk(1, 11, 7, syscall.F_WRLCK), &out)
	s.Equal([]uint64{10, 10, 10, 10}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestOwnersAndInodesAreSeparate() {
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_WRLCK))
	s.router.SetLk(nil, lk(1, 11, 8, syscall.F_WRLCK)) // another owner
	s.router.SetLk(nil, lk(2, 12, 7, syscall.F_WRLCK)) // another inode
	s.Equal([]uint64{10, 11, 12}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestUnlockAloneClaimsNothing() {
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_UNLCK))
	s.router.SetLk(nil, lk(1, 11, 7, syscall.F_WRLCK))
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestFlockBypassesRouting() {
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_WRLCK))
	fl := lk(1, 11, 7, syscall.F_WRLCK)
	fl.LkFlags = fuse.FUSE_LK_FLOCK
	s.router.SetLk(nil, fl)
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
}

func (s *LockRouterSuite) TestCloseOfAnyFdUnlocksOwnerOnce() {
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_WRLCK))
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
	s.router.SetLk(nil, lk(1, 10, 7, syscall.F_WRLCK))
	rel := &fuse.ReleaseIn{Fh: 10}
	rel.NodeId = 1
	s.router.Release(nil, rel)
	s.router.SetLk(nil, lk(1, 11, 7, syscall.F_WRLCK)) // fh 10 may be reused elsewhere now
	s.Equal([]uint64{10, 11}, s.raw.lockFhs)
	s.flush(1, 11, 7)
	s.Require().Len(s.raw.unlocks, 1)
	s.Equal(uint64(11), s.raw.unlocks[0].Fh)
}
