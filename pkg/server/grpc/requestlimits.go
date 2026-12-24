package grpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// maxStringField bounds every string of a request. The longest useful one is a
// path (4096 bytes on Linux); without a limit each may be as large as a message,
// and an open file or a waiting request holds on to its own.
const maxStringField = 16 << 10

// checkStrings refuses a request with an overlong string, at any depth. File
// data travels as bytes and is not affected.
func checkStrings(req any) error {
	if m, ok := req.(proto.Message); ok && !stringsFit(m.ProtoReflect()) {
		return status.Errorf(codes.InvalidArgument, "a name or path in the request is longer than %d bytes", maxStringField)
	}
	return nil
}

func stringsFit(m protoreflect.Message) bool {
	fits := true
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			// No request has one.
		case fd.IsList():
			for i := range v.List().Len() {
				fits = fits && valueFits(fd, v.List().Get(i))
			}
		default:
			fits = valueFits(fd, v)
		}
		return fits
	})
	return fits
}

func valueFits(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return len(v.String()) <= maxStringField
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return stringsFit(v.Message())
	default:
		return true
	}
}

func limitStringsUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := checkStrings(req); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func limitStringsStream(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(srv, &stringLimitStream{ss})
}

type stringLimitStream struct{ grpc.ServerStream }

func (s *stringLimitStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	return checkStrings(m)
}
