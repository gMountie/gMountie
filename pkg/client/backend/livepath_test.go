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
	s.Equal("u", victim.Get(), "still only a place to look")
	s.True(victim.Detached())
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

// TestRemoteChanges: what other clients do to a name must not send this
// client's work on the open file to another one.
func (s *LivePathSuite) TestRemoteChanges() {
	mine, theirs := FileID{Ino: 1, Gen: 1}, FileID{Ino: 2, Gen: 2}
	for name, t := range map[string]struct {
		change   RemoteChange
		path     string
		detached bool
	}{
		"renamed":             {RemoteChange{Kind: RemoteRenamed, Path: "d/f", NewPath: "g", File: mine}, "g", true},
		"renamed, unknown":    {RemoteChange{Kind: RemoteRenamed, Path: "d/f", NewPath: "g"}, "g", true},
		"another one renamed": {RemoteChange{Kind: RemoteRenamed, Path: "d/f", NewPath: "g", File: theirs}, "d/f", false},
		"directory renamed":   {RemoteChange{Kind: RemoteRenamed, Path: "d", NewPath: "e", File: theirs}, "e/f", true},
		"replaced":            {RemoteChange{Kind: RemoteRenamed, Path: "x", NewPath: "d/f", File: theirs}, "d/f", true},
		"arrived here":        {RemoteChange{Kind: RemoteRenamed, Path: "x", NewPath: "d/f", File: mine}, "d/f", false},
		"deleted":             {RemoteChange{Kind: RemoteDeleted, Path: "d/f", File: mine}, "d/f", true},
		"another one deleted": {RemoteChange{Kind: RemoteDeleted, Path: "d/f", File: theirs}, "d/f", false},
		"directory deleted":   {RemoteChange{Kind: RemoteDeleted, Path: "d", File: theirs}, "d/f", true},
		"written":             {RemoteChange{Kind: RemoteMutated, Path: "d/f", File: mine}, "d/f", false},
		"similar name":        {RemoteChange{Kind: RemoteDeleted, Path: "d/fo", File: mine}, "d/f", false},
	} {
		var o OpenPaths
		p := NewLivePath("d/f").Of(mine)
		o.Add(p)
		o.Remote(t.change)
		s.Equal(t.path, p.Get(), name)
		s.Equal(t.detached, p.Detached(), name)
	}
}
