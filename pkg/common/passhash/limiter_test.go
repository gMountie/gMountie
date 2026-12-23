package passhash

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
)

type LimiterSuite struct{ suite.Suite }

func TestLimiterSuite(t *testing.T) { suite.Run(t, new(LimiterSuite)) }

// TestSlotsAreFew: each slot is 64 MiB that a stranger can make the server use.
func (s *LimiterSuite) TestSlotsAreFew() {
	s.GreaterOrEqual(cap(NewLimiter()), 2)
	s.LessOrEqual(cap(NewLimiter()), 8)
}

func (s *LimiterSuite) TestWaitsForASlot() {
	l := make(Limiter, 1)
	l <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := l.Verify(ctx, "", "")
	s.ErrorIs(err, context.Canceled)
}
