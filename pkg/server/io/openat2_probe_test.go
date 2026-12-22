//go:build linux

package io

import (
	"testing"

	"github.com/stretchr/testify/suite"
	"golang.org/x/sys/unix"
)

type Openat2ProbeSuite struct{ suite.Suite }

func TestOpenat2ProbeSuite(t *testing.T) { suite.Run(t, new(Openat2ProbeSuite)) }

// A sandbox that blocks openat2 must stop the server, not leave it running with
// every file operation failing.
func (s *Openat2ProbeSuite) TestVolumeIsRefusedWithoutOpenat2() {
	real := openat2
	defer func() { openat2 = real }()

	_, err := NewConfinedLoopbackFileSystem(s.T().TempDir())
	s.Require().NoError(err)

	openat2 = func(int, string, *unix.OpenHow) (int, error) { return -1, unix.ENOSYS }
	_, err = NewConfinedLoopbackFileSystem(s.T().TempDir())
	s.Require().ErrorIs(err, unix.ENOSYS)
	s.Contains(err.Error(), "RestrictSUIDSGID")
}
