package service

import (
	"context"
	"testing"

	"go.gmountie.dev/gmountie/pkg/common"
	"go.gmountie.dev/gmountie/pkg/common/passhash"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type LoginErrorSuite struct{ suite.Suite }

func TestLoginErrorSuite(t *testing.T) { suite.Run(t, new(LoginErrorSuite)) }

// TestReasonStaysOnTheServer: the log can tell a wrong password from an unknown
// user, the client can't.
func (s *LoginErrorSuite) TestReasonStaysOnTheServer() {
	hash, err := passhash.HashFast("right")
	s.Require().NoError(err)
	svc := NewBasicAuthService(map[string]string{"alice": hash})
	login := func(user, password string) *LoginError {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
			common.MetadataAuthBasicUsername, user, common.MetadataAuthBasicPassword, password))
		_, err := svc.Authorize(ctx, "Create")
		var refused *LoginError
		s.Require().ErrorAs(err, &refused)
		return refused
	}
	wrong, unknown := login("alice", "wrong"), login("mallory", "right")
	s.Equal("wrong_password", wrong.Reason)
	s.Equal("unknown_user", unknown.Reason)
	s.Equal("mallory", unknown.Username)
	s.Equal(codes.Unauthenticated, status.Code(wrong))
	s.Equal(status.Convert(wrong).Message(), status.Convert(unknown).Message())
}
