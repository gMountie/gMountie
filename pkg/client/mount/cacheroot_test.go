package mount

import (
	"testing"

	"go.gmountie.dev/gmountie/pkg/client/config"

	"github.com/stretchr/testify/suite"
)

type CacheRootSuite struct{ suite.Suite }

func TestCacheRootSuite(t *testing.T) { suite.Run(t, new(CacheRootSuite)) }

func (s *CacheRootSuite) TestServersDoNotShareACache() {
	a := CacheRoot("/c", "one.example:9449", "shared")
	s.Equal("/c/one.example_9449/shared", a)
	s.NotEqual(a, CacheRoot("/c", "two.example:9449", "shared"))
	s.Equal("/c/___1__9449/shared", CacheRoot("/c", "[::1]:9449", "shared"))
}

// TestServerSuppliedNameCannotLeaveTheCache: with --volume omitted the name comes
// from the server.
func (s *CacheRootSuite) TestServerSuppliedNameCannotLeaveTheCache() {
	m := NewSingleVolumeMounter(nil, nil, config.CacheConfig{}, config.WALConfig{}, false)
	for _, name := range []string{"../../.ssh", "..", "a/b", ""} {
		s.Require().Error(m.Mount(name, s.T().TempDir()), "%q", name)
	}
}
