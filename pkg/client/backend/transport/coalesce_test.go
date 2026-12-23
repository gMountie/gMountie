package transport

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type CoalesceTestSuite struct {
	suite.Suite
}

func (s *CoalesceTestSuite) append(c *WriteCoalescer, data string, off int64, ok, full bool) {
	s.T().Helper()
	gotOK, gotFull := c.Append([]byte(data), off)
	s.Equal(ok, gotOK, "ok")
	s.Equal(full, gotFull, "full")
}

func (s *CoalesceTestSuite) TestContiguousWritesBecomeOneBatch() {
	c := NewWriteCoalescer(1 << 20)
	s.append(c, "aaa", 10, true, false)
	s.append(c, "bbb", 13, true, false)
	p := c.Take(true)
	s.Require().NotNil(p)
	s.Equal(int64(10), p.Offset)
	s.Equal("aaabbb", string(p.Data))
	s.True(p.Fused)
	s.NotEmpty(p.RequestID)
}

func (s *CoalesceTestSuite) TestDiscontiguousWriteIsNotBuffered() {
	c := NewWriteCoalescer(1 << 20)
	s.append(c, "aaa", 0, true, false)
	s.append(c, "zzz", 100, false, false)
	s.Equal("aaa", string(c.Take(false).Data))
}

func (s *CoalesceTestSuite) TestFullBufferTakesNoMore() {
	c := NewWriteCoalescer(4)
	s.append(c, "0123456789", 7, true, true)
	s.append(c, "x", 17, false, true)
	s.Equal("0123456789", string(c.Take(false).Data), "never truncated")
}

// TestUnsettledBatchStays: until its fate is known a batch counts as pending
// and is handed out again unchanged, before anything written since.
func (s *CoalesceTestSuite) TestUnsettledBatchStays() {
	c := NewWriteCoalescer(1 << 20)
	s.append(c, "first", 0, true, false)
	p := c.Take(true)
	s.True(c.HasPending())
	s.True(c.Unsent())
	s.append(c, "later", 5, true, false)
	s.Same(p, c.Take(false))
	s.Equal("first", string(p.Data))
	s.True(p.Fused, "a resend uses the same RPC")
	c.Settle()
	s.False(c.Unsent())
	q := c.Take(false)
	s.Equal("later", string(q.Data))
	s.Equal(int64(5), q.Offset)
	s.NotEqual(p.RequestID, q.RequestID)
	c.Settle()
	s.False(c.HasPending())
	s.Nil(c.Take(false))
}

// TestBatchIsNotAliased: bytes appended later must not change a batch that is
// on the wire.
func (s *CoalesceTestSuite) TestBatchIsNotAliased() {
	c := NewWriteCoalescer(1 << 20)
	s.append(c, "hello", 0, true, false)
	p := c.Take(false)
	s.append(c, "world", 0, true, false)
	s.Equal("hello", string(p.Data))
}

func TestCoalesceSuite(t *testing.T) {
	suite.Run(t, new(CoalesceTestSuite))
}
