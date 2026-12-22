package mount

import (
	"testing"
	"time"

	grpcmocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/grpc"
	protomocks "go.gmountie.dev/gmountie/internal/mocks/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/client/config"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type MountParamsSuite struct {
	suite.Suite
	client *grpcmocks.MockClient
}

func (s *MountParamsSuite) SetupTest() {
	s.client = grpcmocks.NewMockClient(s.T())
	s.client.EXPECT().MetaTimeout().Return(2 * time.Second).Maybe()
}

// TestRawIDsSkipsWhoAmI verifies that rawIDs=true runs Version negotiation but
// skips WhoAmI, returns the configured MaxWriteBytes, DefaultPermissions=false,
// and a nil rewriter.
func (s *MountParamsSuite) TestRawIDsSkipsWhoAmI() {
	ver := protomocks.NewMockVersionServiceClient(s.T())
	ver.EXPECT().Get(mock.Anything, mock.Anything).
		Return(&proto.VersionReply{FrameSizeBytes: 0}, nil).Once()
	s.client.EXPECT().Version().Return(ver).Once()

	params, rewriter, err := negotiateMountParams(s.client, &config.FUSEConfig{MaxWriteBytes: 1 << 20}, true, "vol")
	s.Require().NoError(err)
	s.Equal(1<<20, params.MaxWriteBytes)
	s.False(params.DefaultPermissions)
	s.Nil(rewriter)
}

// TestSquashModeReturnsRewriterAndDefaultPermissions verifies that when
// rawIDs=false and the server responds with mapping_mode="squash", the function
// returns DefaultPermissions=true and a non-nil rewriter.
func (s *MountParamsSuite) TestSquashModeReturnsRewriterAndDefaultPermissions() {
	ver := protomocks.NewMockVersionServiceClient(s.T())
	ver.EXPECT().Get(mock.Anything, mock.Anything).
		Return(&proto.VersionReply{FrameSizeBytes: 0}, nil).Once()
	s.client.EXPECT().Version().Return(ver).Once()

	identity := &proto.Identity{
		Uid:         1000,
		PrimaryGid:  1000,
		Gids:        []uint32{1000},
		MappingMode: mappingModeSquash,
	}
	s.client.EXPECT().WhoAmI(mock.Anything, "vol").Return(identity, nil).Once()

	params, rewriter, err := negotiateMountParams(s.client, &config.FUSEConfig{MaxWriteBytes: 1 << 20}, false, "vol")
	s.Require().NoError(err)
	s.Equal(1<<20, params.MaxWriteBytes)
	s.True(params.DefaultPermissions)
	s.NotNil(rewriter)
}

// TestRefusedIdentityFailsTheMount: a user the volume has no mapping for gets
// told so, instead of a mount on which everything fails.
func (s *MountParamsSuite) TestRefusedIdentityFailsTheMount() {
	ver := protomocks.NewMockVersionServiceClient(s.T())
	ver.EXPECT().Get(mock.Anything, mock.Anything).Return(&proto.VersionReply{}, nil).Once()
	s.client.EXPECT().Version().Return(ver).Once()
	s.client.EXPECT().WhoAmI(mock.Anything, "vol").
		Return(nil, status.Error(codes.PermissionDenied, "whoami: no mapping for bob")).Once()

	_, _, err := negotiateMountParams(s.client, &config.FUSEConfig{MaxWriteBytes: 1 << 20}, false, "vol")
	s.ErrorContains(err, "no mapping for bob")
}

func TestMountParamsSuite(t *testing.T) {
	suite.Run(t, new(MountParamsSuite))
}
