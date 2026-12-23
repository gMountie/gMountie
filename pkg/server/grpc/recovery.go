package grpc

import (
	"context"
	"runtime/debug"

	"go.gmountie.dev/gmountie/pkg/utils/log"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recoverUnary and recoverStream turn a panic in a handler into an Internal
// error of that one request: a bug there must not end every user's mount.
func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (_ any, err error) {
	defer func() { recovered(recover(), info.FullMethod, &err) }()
	return handler(ctx, req)
}

func recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer func() { recovered(recover(), info.FullMethod, &err) }()
	return handler(srv, ss)
}

func recovered(p any, method string, err *error) {
	if p == nil {
		return
	}
	log.Log.Error("panic in a request; please report it as a bug",
		zap.String("method", method), zap.Any("panic", p), zap.ByteString("stack", debug.Stack()))
	*err = status.Error(codes.Internal, "internal server error")
}
