package backend

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type LivePathSuite struct{ suite.Suite }

func TestLivePathSuite(t *testing.T) { suite.Run(t, new(LivePathSuite)) }

func (s *LivePathSuite) TestRenameMovesFileAndDescendants() {
	var o OpenPaths
	f, under, other, sibling := NewLivePath("a/f"), NewLivePath("a/d/g"), NewLivePath("b/f"), NewLivePath("ab/f")
	for _, p := range []*LivePath{f, under, other, sibling} {
		o.Add(p)
	}
	s.Equal(1, o.Rename("a/f", "x/f"))
	s.Equal("x/f", f.Get())
	s.Equal(1, o.Rename("a", "z"))
	s.Equal("z/d/g", under.Get())
	s.Equal("b/f", other.Get())
	s.Equal("ab/f", sibling.Get(), "a prefix that is not a path component does not match")
}

func (s *LivePathSuite) TestRenameOntoOpenFileDetachesIt() {
	var o OpenPaths
	victim, mover := NewLivePath("t"), NewLivePath("s")
	o.Add(victim)
	o.Add(mover)
	o.Rename("s", "t")
	s.True(victim.Detached(), "the replaced file's handle names a different file now")
	s.Equal("t", mover.Get())
	s.False(mover.Detached())
	o.Rename("t", "u")
	s.Equal("u", mover.Get())
	s.Equal("t", victim.Get(), "a detached path follows nothing")
}

func (s *LivePathSuite) TestUnlinkDetachesAndRemoveForgets() {
	var o OpenPaths
	p := NewLivePath("f")
	o.Add(p)
	o.Unlink("f")
	s.True(p.Detached())
	q := NewLivePath("g")
	o.Add(q)
	o.Remove(q)
	s.Equal(0, o.Rename("g", "h"))
	s.Equal("g", q.Get())
}
