package commands

import (
	"errors"
	"testing"

	pkgerrors "github.com/pkg/errors"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ClientErrSuite struct{ suite.Suite }

func TestClientErrSuite(t *testing.T) { suite.Run(t, new(ClientErrSuite)) }

func (s *ClientErrSuite) TestUnreachable() {
	err := remediate(errors.New("connection refused"), "host:9449", "shared", "")
	s.Contains(err.Error(), "unreachable")
	s.Contains(err.Error(), "host:9449")
}

func (s *ClientErrSuite) TestAuthFailed() {
	err := remediate(status.Error(codes.Unauthenticated, "bad creds"), "host:9449", "shared", "")
	s.Contains(err.Error(), "login refused")
	s.NotContains(err.Error(), "genpass", "a client user can't do anything with a hash")
}

func (s *ClientErrSuite) TestVolumeDenied() {
	err := remediate(status.Error(codes.PermissionDenied, "denied"), "host:9449", "shared", "")
	s.Contains(err.Error(), `no access to volume "shared"`)
	s.Contains(err.Error(), "gmountie ls host:9449")
}

func (s *ClientErrSuite) TestVolumeNotFound() {
	err := remediate(status.Error(codes.NotFound, "no volume"), "host:9449", "shared", "")
	s.Contains(err.Error(), "shared")
	s.Contains(err.Error(), "gmountie ls")
}

func (s *ClientErrSuite) TestNilPassesThrough() {
	s.NoError(remediate(nil, "host:9449", "shared", ""))
}

// TestPlainErrorPassesThrough verifies the auto-resolve guidance errors (a plain
// non-gRPC, non-unreachable error) reach the user verbatim — remediate must not
// bury "pass --volume: photos, music" under an "unreachable" prefix. The empty
// volume passed here mirrors the multi-volume call site where volumeName is "".
func (s *ClientErrSuite) TestPlainErrorPassesThrough() {
	err := remediate(errors.New("multiple volumes available, pass --volume: photos, music"), "host:9449", "", "")
	s.Equal("multiple volumes available, pass --volume: photos, music", err.Error())
}

// TestUnreachableShowsRootCauseOnly: the nested gRPC wrapping is stripped.
func (s *ClientErrSuite) TestUnreachableShowsRootCauseOnly() {
	err := remediate(status.Error(codes.Unavailable,
		`connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:1: connect: connection refused"`),
		"127.0.0.1:1", "", "")
	s.Contains(err.Error(), "unreachable")
	s.Contains(err.Error(), "dial tcp 127.0.0.1:1: connect: connection refused")
	s.NotContains(err.Error(), "rpc error")
	s.NotContains(err.Error(), "transport:")
}

// TestTLSFailureIsNotReportedAsUnreachable: grpc-go reports a failed TLS
// handshake as Unavailable; it used to read "unreachable — check the firewall".
func (s *ClientErrSuite) TestTLSFailureIsNotReportedAsUnreachable() {
	cases := map[string]string{
		"x509: certificate signed by unknown authority":                             "not signed by a trusted CA",
		"server cert fingerprint changed; if this is intentional, remove the entry": "changed since it was first trusted",
		"x509: certificate is valid for gmountie-server, not 10.0.0.5":              "does not match the address",
		"tls: first record does not look like a TLS handshake":                      "not speaking TLS",
	}
	for cause, want := range cases {
		err := remediate(status.Error(codes.Unavailable,
			`connection error: desc = "transport: authentication handshake failed: `+cause+`"`), "h:9449", "", "")
		s.Contains(err.Error(), want, cause)
		s.NotContains(err.Error(), "unreachable", cause)
		s.Contains(err.Error(), cause)
	}
}

// TestSuggestedCommandsNameTheUser: `gmountie ls host` alone asks for a user.
func (s *ClientErrSuite) TestSuggestedCommandsNameTheUser() {
	for _, code := range []codes.Code{codes.NotFound, codes.PermissionDenied} {
		err := remediate(status.Error(code, "x"), "h:9449", "shared", "alice")
		s.Contains(err.Error(), "`gmountie ls alice@h:9449`")
	}
}

// TestAnotherReleaseIsNotAWrongPassword: a server that looks for the login in
// another place finds none, whatever the password is.
func (s *ClientErrSuite) TestAnotherReleaseIsNotAWrongPassword() {
	err := remediate(status.Error(codes.Unauthenticated, "user or password is not provided"), "h:9449", "", "alice")
	s.Contains(err.Error(), "another version")
	s.NotContains(err.Error(), "check the username and password")
}

// TestLoginOfTheWrongKind: the server wants a password and the client has a
// certificate, or the other way round.
func (s *ClientErrSuite) TestLoginOfTheWrongKind() {
	err := remediate(status.Error(codes.Unauthenticated, "user or password is not provided"), "h:9449", "", "")
	s.Contains(err.Error(), "wants a username and password")
	err = remediate(status.Error(codes.Unavailable,
		`connection error: desc = "error reading server preface: remote error: tls: certificate required"`), "h:9449", "", "alice")
	s.Contains(err.Error(), "accepts only clients with a certificate")
}

func (s *ClientErrSuite) TestTooManyMounts() {
	err := remediate(status.Error(codes.ResourceExhausted,
		"too many mounts for this user (server.session.max_per_user)"), "h:9449", "shared", "alice")
	s.Contains(err.Error(), "unmount one")
	s.NotContains(err.Error(), "rpc error")
}

func (s *ClientErrSuite) TestCauseKeepsItsOwnQuote() {
	s.Equal(`no volume "x"`, rootCause(status.Error(codes.NotFound, `no volume "x"`)))
	s.Equal(`dial tcp: lookup "h"`, rootCause(status.Error(codes.Unavailable,
		`connection error: desc = "transport: Error while dialing: dial tcp: lookup "h""`)))
}

func (s *ClientErrSuite) TestStatusNamesACertificateProblem() {
	tlsErr := func(cause string) error {
		return status.Error(codes.Unavailable, `connection error: desc = "transport: authentication handshake failed: `+cause+`"`)
	}
	s.Contains(sessionProblem(tlsErr("server cert fingerprint changed; remove the entry")), "certificate changed")
	s.Contains(sessionProblem(tlsErr("x509: certificate has expired")), "certificate not accepted")
	s.Contains(sessionProblem(tlsErr("remote error: tls: expired certificate")), "client certificate refused")
	s.Equal("server unreachable", sessionProblem(status.Error(codes.Unavailable, "connection refused")))
}

func (s *ClientErrSuite) TestLooksLikeAddress() {
	for arg, want := range map[string]bool{
		"admin@host:9449/shared": true,
		"host:9449/shared":       true,
		"https://host/shared":    true,
		"/mnt/a@b":               false,
		"./a@b":                  false,
		"mnt/shared":             false,
	} {
		s.Equal(want, looksLikeAddress(arg), arg)
	}
}

// TestCauseWithoutWrapping: errors arrive wrapped by the client library.
func (s *ClientErrSuite) TestCauseWithoutWrapping() {
	for _, code := range []codes.Code{codes.NotFound, codes.PermissionDenied, codes.Unauthenticated} {
		err := remediate(pkgerrors.Wrap(status.Error(code, "the cause"), "resolve volume location"), "h:9449", "shared", "alice")
		s.NotContains(err.Error(), "rpc error")
		s.NotContains(err.Error(), "resolve volume location")
	}
}
