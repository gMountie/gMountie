package grpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RecoverySuite struct{ suite.Suite }

func TestRecoverySuite(t *testing.T) { suite.Run(t, new(RecoverySuite)) }

func (s *RecoverySuite) TestPanicFailsOnlyTheRequest() {
	_, err := recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/x/Y"},
		func(context.Context, any) (any, error) { panic("secret detail") })
	s.Equal(codes.Internal, status.Code(err))
	s.NotContains(err.Error(), "secret detail")

	err = recoverStream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/x/Z"},
		func(any, grpc.ServerStream) error { panic("secret detail") })
	s.Equal(codes.Internal, status.Code(err))
	s.NotContains(err.Error(), "secret detail")
}

func (s *RecoverySuite) TestResultsPassThrough() {
	want := status.Error(codes.NotFound, "none")
	got, err := recoverUnary(context.Background(), nil, &grpc.UnaryServerInfo{},
		func(context.Context, any) (any, error) { return 7, want })
	s.Equal(7, got)
	s.Equal(want, err)
	s.Require().NoError(recoverStream(nil, nil, &grpc.StreamServerInfo{},
		func(any, grpc.ServerStream) error { return nil }))
}
