package grpc

import (
	"context"

	"google.golang.org/grpc"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/service"
)

// longLivedStreams are the streams that live as long as a mount does. A
// graceful stop waits for every in-flight RPC, and these never end on their
// own — so GracefulStop always ran into the shutdown deadline and fell back to
// a hard stop, cutting in-flight Apply streams and unary RPCs too. On
// shutdown their context is cancelled, so they end promptly and the drain
// waits only for real work.
var longLivedStreams = map[string]bool{
	proto.SessionService_Keepalive_FullMethodName: true,
	proto.RpcFs_Subscribe_FullMethodName:          true,
	proto.RpcFs_Recall_FullMethodName:             true,
}

// shutdownStreamInterceptor cancels a long-lived stream's context once
// shutdown is closed.
func shutdownStreamInterceptor(shutdown <-chan struct{}) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !longLivedStreams[info.FullMethod] {
			return handler(srv, ss)
		}
		ctx, cancel := context.WithCancel(ss.Context())
		defer cancel()
		go func() {
			select {
			case <-shutdown:
				cancel()
			case <-ctx.Done():
			}
		}()
		return handler(srv, &ctxStream{ServerStream: ss, ctx: ctx})
	}
}

// revokedStreamInterceptor ends a long-lived stream when the certificate of its
// connection is revoked. Every new RPC is checked (AuthInterceptor), but these
// go on for as long as the mount does, and the session may have moved on to a
// renewed certificate.
func revokedStreamInterceptor(revoked *service.RevocationStore) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		serial, ok := service.VerifiedCertSerial(ss.Context())
		if !ok || revoked == nil || !longLivedStreams[info.FullMethod] {
			return handler(srv, ss)
		}
		ctx, cancel := context.WithCancel(ss.Context())
		defer cancel()
		go func() {
			for {
				changed := revoked.Changed()
				if revoked.IsBlocked(serial) {
					cancel()
					return
				}
				select {
				case <-changed:
				case <-ctx.Done():
					return
				}
			}
		}()
		err := handler(srv, &ctxStream{ServerStream: ss, ctx: ctx})
		if revoked.IsBlocked(serial) {
			return errCertRevoked
		}
		return err
	}
}

// ctxStream overrides a ServerStream's context.
type ctxStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *ctxStream) Context() context.Context { return s.ctx }
