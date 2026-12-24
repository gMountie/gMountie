package grpc

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/proto"
)

type RequestLimitsSuite struct{ suite.Suite }

func TestRequestLimitsSuite(t *testing.T) { suite.Run(t, new(RequestLimitsSuite)) }

func (s *RequestLimitsSuite) TestOverlongStrings() {
	long := strings.Repeat("x", maxStringField+1)
	refused := func(req any) { s.Equal(codes.InvalidArgument, status.Code(checkStrings(req))) }
	refused(&proto.OpenRequest{Path: long})
	refused(&proto.OpenRequest{Volume: long})
	refused(&proto.WalOp{Op: &proto.WalOp_Create{Create: &proto.CreateRequest{Path: long}}})

	s.NoError(checkStrings(&proto.OpenRequest{Path: long[1:]}))
	s.NoError(checkStrings(&proto.WriteRequest{Data: []byte(long + long)}), "file data has its own limit")
}
