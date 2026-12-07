package mount

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type MacFUSEOptionsSuite struct{ suite.Suite }

func TestMacFUSEOptionsSuite(t *testing.T) { suite.Run(t, new(MacFUSEOptionsSuite)) }

func (s *MacFUSEOptionsSuite) TestGoFuseMacFUSEOptions() {
	// Bare option strings for go-fuse's MountOptions.Options (NO "-o" prefixes,
	// NO iosize — iosize rides MountOptions.MaxWrite, emitted by mount_darwin.go).
	// auto_xattr (true) lets macFUSE store FinderInfo in ._ files so Finder
	// copies work; false keeps the ._-suppressing noappledouble.
	s.Equal([]string{"volname=photos", "local", "auto_xattr"},
		goFuseMacFUSEOptions("photos", true))
	s.Equal([]string{"volname=photos", "local", "noappledouble"},
		goFuseMacFUSEOptions("photos", false))
}
