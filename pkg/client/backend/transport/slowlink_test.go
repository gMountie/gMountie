package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type SlowLinkSuite struct {
	suite.Suite
	client *fakeRetryClient
}

func (s *SlowLinkSuite) SetupTest() {
	s.client = &fakeRetryClient{id: "A", life: context.Background(), window: 300 * time.Millisecond}
}

// TestSteadyBytesNeverTimeOut: the time limit and the retry window are for a
// server that does not answer, not for a slow line.
func (s *SlowLinkSuite) TestSteadyBytesNeverTimeOut() {
	t := &transfer{load: &linkLoad{}}
	_, err := retryTransfer(s.client, context.Background(), "Read", classFdOp, 50*time.Millisecond, t,
		func(ctx context.Context) (int, error) {
			for range 40 { // 800 ms in all
				select {
				case <-ctx.Done():
					return 0, status.FromContextError(ctx.Err()).Err()
				case <-time.After(20 * time.Millisecond):
					t.progress()
				}
			}
			return 1, nil
		})
	s.NoError(err)
}

// TestSilenceTimesOutAndRetries: without bytes an attempt still ends, counts as
// a timeout (gRPC calls it cancelled), and the whole op ends with the window.
func (s *SlowLinkSuite) TestSilenceTimesOutAndRetries() {
	attempts := 0
	start := time.Now()
	_, err := retryTransfer(s.client, context.Background(), "Read", classFdOp, 50*time.Millisecond, &transfer{load: &linkLoad{}},
		func(ctx context.Context) (int, error) {
			attempts++
			<-ctx.Done()
			return 0, status.FromContextError(ctx.Err()).Err()
		})
	s.Equal(codes.DeadlineExceeded, status.Code(err))
	s.Greater(attempts, 1)
	s.Less(time.Since(start), 5*time.Second)
}

// TestProgressRestartsTheWindow: a connection that drops again and again still
// gets a large read done as long as each attempt brings some of it.
func (s *SlowLinkSuite) TestProgressRestartsTheWindow() {
	t := &transfer{load: &linkLoad{}}
	attempts := 0
	_, err := retryTransfer(s.client, context.Background(), "Read", classFdOp, time.Second, t,
		func(context.Context) (int, error) {
			attempts++
			time.Sleep(60 * time.Millisecond)
			t.progress()
			if attempts < 8 { // well over the window in all
				return 0, status.Error(codes.Unavailable, "cut")
			}
			return 1, nil
		})
	s.Require().NoError(err)
	s.Equal(8, attempts)
}

// TestLoadExtendsTheLimit: requests that started later share the line, so the
// limit of one that is already running grows with them.
func (s *SlowLinkSuite) TestLoadExtendsTheLimit() {
	load := &linkLoad{}
	ctx, cancel, expired := attemptContext(context.Background(), 50*time.Millisecond, &transfer{load: load}, true)
	defer cancel()
	end := load.begin(minLinkRate / 2) // worth half a second
	select {
	case <-ctx.Done():
		s.Fail("gave up although bytes were still under way")
	case <-time.After(250 * time.Millisecond):
	}
	end()
	s.Eventually(func() bool { return errors.Is(ctx.Err(), context.Canceled) && expired() }, 3*time.Second, 10*time.Millisecond)
	s.Zero(load.extra())
}

func TestSlowLinkSuite(t *testing.T) { suite.Run(t, new(SlowLinkSuite)) }
