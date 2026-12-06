package grpc

import (
	"testing"
	"time"

	"go.gmountie.dev/gmountie/pkg/client/config"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// NewClientDefaultsSuite verifies that NewClient with no options produces
// PerFileConfig values identical to the config.Default* constants.  The test
// references the constants — not literals — so a future constant change forces
// a deliberate review rather than silently widening the gap again.
type NewClientDefaultsSuite struct {
	suite.Suite
}

func (s *NewClientDefaultsSuite) TestPerFileConfigMatchesConfigDefaults() {
	c, err := NewClient("127.0.0.1:9",
		WithDialOptions([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}),
	)
	s.Require().NoError(err)
	defer func() { _ = c.Close() }()

	pf := c.(*ClientImpl).PerFileConfig()
	s.Equal(config.DefaultReadaheadChunkBytes, pf.ReadaheadChunkBytes,
		"ReadaheadChunkBytes must match config default (was 16× smaller before the fix)")
	s.Equal(config.DefaultReadaheadThreshold, pf.ReadaheadThreshold,
		"ReadaheadThreshold must match config default")
	s.Equal(config.DefaultReadaheadWindow, pf.ReadaheadWindow,
		"ReadaheadWindow must match config default (was hardcoded 1, not wired to the config default, before the fix)")
	s.Equal(config.DefaultWriteCoalesceBytes, pf.WriteCoalesceBytes,
		"WriteCoalesceBytes must match config default")
}

func (s *NewClientDefaultsSuite) TestTimeoutsMatchConfigDefaults() {
	c, err := NewClient("127.0.0.1:9",
		WithDialOptions([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}),
	)
	s.Require().NoError(err)
	defer func() { _ = c.Close() }()

	s.Equal(config.DefaultRpcTimeoutMeta, c.(*ClientImpl).MetaTimeout())
	s.Equal(config.DefaultRpcTimeoutIO, c.(*ClientImpl).IOTimeout())
	s.Equal(config.DefaultRpcRetryWindow, c.(*ClientImpl).RetryWindow())
}

func TestNewClientDefaultsSuite(t *testing.T) {
	suite.Run(t, new(NewClientDefaultsSuite))
}

// RPCOptions is the one mapping from rpc.* config to client behavior, used by
// production clients and the e2e harness alike: every field must land on the
// client, including the ones ClientImpl has no built-in default for (the
// connection pool and the dial options: keepalive, message caps, windows).
func (s *NewClientDefaultsSuite) TestRPCOptionsMapsEveryField() {
	rpc, err := config.NewRpcConfig(nil)
	s.Require().NoError(err)
	rpc.Connections = 3
	rpc.RetryWindow = 42 * time.Second
	rpc.TimeoutMeta, rpc.TimeoutIO = 7*time.Second, 9*time.Second
	rpc.ReadaheadChunkBytes, rpc.ReadaheadThreshold, rpc.ReadaheadWindow = 1<<18, 5, 6
	rpc.WriteCoalesceBytes = 1 << 19

	var c ClientImpl
	for _, opt := range RPCOptions(rpc) {
		opt(&c)
	}
	s.Equal(3, c.connections)
	s.Equal(42*time.Second, c.retryWindow)
	s.Equal(7*time.Second, c.metaTimeout)
	s.Equal(9*time.Second, c.ioTimeout)
	s.Equal(PerFileConfig{ReadaheadChunkBytes: 1 << 18, ReadaheadThreshold: 5, ReadaheadWindow: 6, WriteCoalesceBytes: 1 << 19}, c.perFile)
	// keepalive + default call options + the two flow-control windows.
	s.Len(c.dialOptions, 4)

	rpc.InitialConnWindowBytes, rpc.InitialStreamWindowBytes = 0, 0
	c = ClientImpl{}
	for _, opt := range RPCOptions(rpc) {
		opt(&c)
	}
	s.Len(c.dialOptions, 2, "zero windows leave gRPC's BDP autotuning on")
}
