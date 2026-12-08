package transport

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
)

type CallerCtxSuite struct{ suite.Suite }

func TestCallerCtxSuite(t *testing.T) { suite.Run(t, new(CallerCtxSuite)) }

func (s *CallerCtxSuite) TestBareContextFallsBackToZeroCaller() {
	c := callerFromCtx(context.Background())
	s.Require().NotNil(c.Owner)
	s.Equal(uint32(0), c.Owner.Uid)
}
