package transport

import (
	"context"
	"sync"
	"testing"

	grpcclient "go.gmountie.dev/gmountie/pkg/client/grpc"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
)

// WriterDrainSuite: small writes are acked to the kernel while still buffered
// in a per-fd coalescer. A Read (any fd) or SetAttr on the same path must push
// those bytes to the server FIRST, otherwise the read observes — and the cache
// keeps — pre-write data, and ftruncate is overtaken by an older buffered write.
type WriterDrainSuite struct {
	BackendClientTestSuite
}

func (s *WriterDrainSuite) newWriter() *walHandle {
	h := s.newHandle(grpcclient.PerFileConfig{WriteCoalesceBytes: 4096})
	s.backend.registerWriter(h) // production newFileHandle registers
	return h
}

func (s *WriterDrainSuite) TestReadOnAnotherFdDrainsBufferedWriteFirst() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("new"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	var mu sync.Mutex
	var order []string
	var flushed []byte
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			mu.Lock()
			order = append(order, "write")
			flushed = append([]byte(nil), r.Data...)
			mu.Unlock()
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_OK, Written: uint32(len(r.Data))}, nil
		}).Once()
	rstub := newBackendReadStreamStub(s.T(),
		&proto.ReadFrame{Data: []byte("new"), Status: proto.FsError_FS_OK},
		&proto.ReadFrame{Status: proto.FsError_FS_OK},
	)
	s.fileClient.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(context.Context, *proto.ReadRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[proto.ReadFrame], error) {
			mu.Lock()
			order = append(order, "read")
			mu.Unlock()
			return rstub, nil
		}).Once()

	reader := s.newHandle(grpcclient.PerFileConfig{}) // a second fd on the same path
	dest := make([]byte, 16)
	n, st := s.backend.Read(context.Background(), reader, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("new", string(dest[:n]))
	s.Equal([]string{"write", "read"}, order, "buffered write must reach the server before the read")
	s.Equal("new", string(flushed))

	// The drain flushed the writer (fused WriteAndFlush), so its close-time
	// Flush is free: no second RPC (Once above enforces it).
	s.Equal(proto.FsError_FS_OK, s.backend.Flush(context.Background(), writer))
}

func (s *WriterDrainSuite) TestReleasedWriterIsNotDrained() {
	writer := s.newWriter()
	s.backend.unregisterWriter(writer)
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("x"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	// No streaming Write expectation: a strict mock fails if drained.
	s.backend.drainPathWriters(context.Background(), "/test/path")
	s.fileClient.AssertNumberOfCalls(s.T(), "Write", 0)
}

// TestDrainIgnoresCallerCancellation: the drained bytes belong to another
// handle and were already acked; an interrupted reader must not abort them.
func (s *WriterDrainSuite) TestDrainIgnoresCallerCancellation() {
	writer := s.newWriter()
	_, st := s.backend.Write(context.Background(), writer, 0, []byte("keep"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	var gotCtxErr error
	s.fileClient.EXPECT().WriteAndFlush(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, r *proto.WriteAndFlushRequest, _ ...grpc.CallOption) (*proto.WriteAndFlushReply, error) {
			gotCtxErr = ctx.Err()
			return &proto.WriteAndFlushReply{Status: proto.FsError_FS_OK, Written: uint32(len(r.Data))}, nil
		}).Once()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the triggering op was interrupted
	s.backend.drainPathWriters(ctx, "/test/path")
	s.NoError(gotCtxErr, "drain RPC must not inherit the caller's cancellation")
}

func TestWriterDrainSuite(t *testing.T) {
	suite.Run(t, new(WriterDrainSuite))
}
