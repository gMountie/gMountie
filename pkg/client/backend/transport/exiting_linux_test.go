package transport

import (
	"os"
	"testing"

	"github.com/stretchr/testify/suite"
)

type ExitingSuite struct{ suite.Suite }

func (s *ExitingSuite) TestReadsTheExitFlag() {
	s.True(exiting("12 (a) b (c) D 1 2 3 0 -1 4194372 0 0"))
	s.False(exiting("12 (a) b (c) D 1 2 3 0 -1 4194304 0 0"))
	s.False(exiting(""))
	self, err := os.ReadFile("/proc/self/stat")
	s.Require().NoError(err)
	s.False(exiting(string(self)))
}

func TestExitingSuite(t *testing.T) { suite.Run(t, new(ExitingSuite)) }
