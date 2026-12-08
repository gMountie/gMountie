package vfs

import (
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v3/fuse"
	"github.com/stretchr/testify/suite"
)

// recorder is an AttrSetter that logs each step and can fail one.
type recorder struct {
	steps  []string
	failOn string
	uid    int
	gid    int
	atime  *time.Time
	mtime  *time.Time
}

func (r *recorder) step(name string) syscall.Errno {
	r.steps = append(r.steps, name)
	if name == r.failOn {
		return syscall.EPERM
	}
	return fuse.OK
}
func (r *recorder) Truncate(uint64) syscall.Errno { return r.step("truncate") }
func (r *recorder) Chmod(uint32) syscall.Errno    { return r.step("chmod") }
func (r *recorder) Chown(uid, gid int) syscall.Errno {
	r.uid, r.gid = uid, gid
	return r.step("chown")
}
func (r *recorder) Utimens(a, m *time.Time) syscall.Errno {
	r.atime, r.mtime = a, m
	return r.step("utimens")
}

type ApplySetAttrSuite struct{ suite.Suite }

func TestApplySetAttrSuite(t *testing.T) { suite.Run(t, new(ApplySetAttrSuite)) }

const all = fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_GID | fuse.FATTR_ATIME | fuse.FATTR_MTIME

func (s *ApplySetAttrSuite) TestOrder() {
	r := &recorder{}
	mutated, st := ApplySetAttr(r, &SetAttrIn{Valid: all})
	s.Equal(fuse.OK, st)
	s.True(mutated)
	s.Equal([]string{"truncate", "chmod", "chown", "utimens"}, r.steps)
}

func (s *ApplySetAttrSuite) TestStopsAtFirstFailure() {
	r := &recorder{failOn: "chmod"}
	mutated, st := ApplySetAttr(r, &SetAttrIn{Valid: all})
	s.Equal(syscall.EPERM, st)
	s.True(mutated, "the truncate before the failure applied")
	s.Equal([]string{"truncate", "chmod"}, r.steps)

	r = &recorder{failOn: "truncate"}
	mutated, st = ApplySetAttr(r, &SetAttrIn{Valid: all})
	s.Equal(syscall.EPERM, st)
	s.False(mutated, "nothing applied")
}

func (s *ApplySetAttrSuite) TestNothingSelectedDoesNothing() {
	r := &recorder{}
	mutated, st := ApplySetAttr(r, &SetAttrIn{Size: 1, Mode: 0o600, Uid: 1, Gid: 1})
	s.Equal(fuse.OK, st)
	s.False(mutated)
	s.Empty(r.steps)
}

// A one-sided owner change leaves the other half unchanged (-1), with no
// read-back of the current owner.
func (s *ApplySetAttrSuite) TestOneSidedChown() {
	r := &recorder{}
	ApplySetAttr(r, &SetAttrIn{Valid: fuse.FATTR_UID, Uid: 1000, Gid: 9999})
	s.Equal([2]int{1000, -1}, [2]int{r.uid, r.gid})

	r = &recorder{}
	ApplySetAttr(r, &SetAttrIn{Valid: fuse.FATTR_GID, Uid: 9999, Gid: 3000})
	s.Equal([2]int{-1, 3000}, [2]int{r.uid, r.gid})
}

// Only selected times are applied; an unselected one is nil (UTIME_OMIT)
// even when the input carries it.
func (s *ApplySetAttrSuite) TestOnlySelectedTimes() {
	at, mt := time.Unix(1, 0), time.Unix(2, 0)
	r := &recorder{}
	ApplySetAttr(r, &SetAttrIn{Valid: fuse.FATTR_MTIME, Atime: &at, Mtime: &mt})
	s.Nil(r.atime)
	s.Equal(&mt, r.mtime)
}
