package transport

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type InterruptSuite struct{ suite.Suite }

// TestOnlyQuitSignalsEndAnOp: SIGWINCH and SIGCHLD also interrupt the syscall,
// but failing the op for them breaks programs that handle them.
func (s *InterruptSuite) TestOnlyQuitSignalsEndAnOp() {
	st := func(pnd, shd, blk string) string {
		return "Name:\tx\nSigQ:\t1/2\nSigPnd:\t" + pnd + "\nShdPnd:\t" + shd + "\nSigBlk:\t" + blk + "\n"
	}
	const none, winch, sigint, kill, chld = "0000000000000000", "0000000008000000", "0000000000000002", "0000000000000100", "0000000000010000"
	s.False(quitPending(st(none, none, none)))
	s.False(quitPending(st(none, winch, none)))
	s.False(quitPending(st(chld, none, none)))
	s.True(quitPending(st(none, sigint, none)))
	s.True(quitPending(st(kill, none, none)))
	s.False(quitPending(st(none, sigint, sigint)), "blocked")
	s.True(quitPending(""), "unreadable: believe the interrupt")
}

func TestInterruptSuite(t *testing.T) { suite.Run(t, new(InterruptSuite)) }
