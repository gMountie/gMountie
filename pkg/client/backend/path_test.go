package backend

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type PathSuite struct{ suite.Suite }

func TestPathSuite(t *testing.T) { suite.Run(t, new(PathSuite)) }

func (s *PathSuite) TestJoinPath() {
	s.Equal("a", JoinPath("", "a"))
	s.Equal("a/b", JoinPath("a", "b"))
	s.Equal("a/b/c", JoinPath("a/b", "c"))
}

func (s *PathSuite) TestParentPath() {
	for p, want := range map[string]string{
		"":      "",
		"/":     "",
		"a":     "",
		"/a":    "",
		"a/b":   "a",
		"a/b/c": "a/b",
	} {
		s.Equal(want, ParentPath(p), "ParentPath(%q)", p)
	}
}

// TestJoinPathIsRawWireForm pins MN-L2: a cache key must equal the raw wire
// path (parent + "/" + name, empty-parent passthrough). Normalising here (as
// path.Join would) lets a cache key stop matching a Subscribe event's path,
// and invalidation misses it.
func (s *PathSuite) TestJoinPathIsRawWireForm() {
	cases := []struct{ parent, name, want string }{
		{"/abs", "x", "/abs/x"}, // absolute parent kept verbatim
		{"a/", "b", "a//b"},     // no normalisation
		{"dir", "..", "dir/.."}, // dotdot not collapsed
	}
	for _, c := range cases {
		s.Equal(c.want, JoinPath(c.parent, c.name), "JoinPath(%q, %q)", c.parent, c.name)
	}
}

func (s *PathSuite) TestSplitPathRoundTrips() {
	s.Empty(BaseName(""))
	for _, p := range []string{"a", "a/b", "a/b/c"} {
		parent, name := SplitPath(p)
		s.Equal(p, JoinPath(parent, name))
	}
}
