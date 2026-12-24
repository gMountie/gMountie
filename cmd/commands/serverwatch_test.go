package commands

import (
	"context"
	"testing"
	"time"

	mockProto "go.gmountie.dev/gmountie/internal/mocks/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ServerWatchSuite struct{ suite.Suite }

func TestServerWatchSuite(t *testing.T) { suite.Run(t, new(ServerWatchSuite)) }

// fakeWatched is a client whose session is fine and whose server answers with err.
type fakeWatched struct {
	version proto.VersionServiceClient
	err     error
}

func (f *fakeWatched) Version() proto.VersionServiceClient { return f.version }
func (f *fakeWatched) WhoAmI(context.Context, string) (*proto.Identity, error) {
	return &proto.Identity{}, f.err
}
func (f *fakeWatched) SessionLive() bool          { return true }
func (f *fakeWatched) SessionProblem() error      { return nil }
func (f *fakeWatched) MetaTimeout() time.Duration { return time.Second }

// TestTellsWhatChangedOnTheServer: an upgrade and a lost volume while the session
// goes on. An outage says nothing about either.
func (s *ServerWatchSuite) TestTellsWhatChangedOnTheServer() {
	release, versionErr := "v1.0.0", error(nil)
	version := mockProto.NewMockVersionServiceClient(s.T())
	version.EXPECT().Get(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, *proto.VersionRequest, ...grpc.CallOption) (*proto.VersionReply, error) {
			return &proto.VersionReply{Version: release}, versionErr
		})
	client := &fakeWatched{version: version}
	w := &serverWatch{client: client, volume: "v"}
	check := func(release string, healthy bool) {
		w.ask()
		var st mountState
		w.refresh(&st)
		s.Equal(release, st.ServerVersion)
		s.Equal(healthy, st.Healthy)
		s.Equal(healthy, st.Problem == "", st.Problem)
	}
	check("v1.0.0", true)
	release, client.err = "v1.1.0", status.Error(codes.PermissionDenied, "no")
	check("v1.1.0", false)
	versionErr, client.err = status.Error(codes.Unavailable, "away"), status.Error(codes.Unavailable, "away")
	check("v1.1.0", false)
	client.err = nil
	check("v1.1.0", true)
}
