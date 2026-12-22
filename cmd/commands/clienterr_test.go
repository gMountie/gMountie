package commands

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ClientErrSuite struct{ suite.Suite }

func TestClientErrSuite(t *testing.T) { suite.Run(t, new(ClientErrSuite)) }

func (s *ClientErrSuite) TestUnreachable() {
	err := remediate(errors.New("connection refused"), "host:9449", "shared")
	s.Contains(err.Error(), "unreachable")
	s.Contains(err.Error(), "host:9449")
}

func (s *ClientErrSuite) TestAuthFailed() {
	err := remediate(status.Error(codes.Unauthenticated, "bad creds"), "host:9449", "shared")
	s.Contains(err.Error(), "login refused")
	s.NotContains(err.Error(), "genpass", "a client user can't do anything with a hash")
}

func (s *ClientErrSuite) TestVolumeDenied() {
	err := remediate(status.Error(codes.PermissionDenied, "denied"), "host:9449", "shared")
	s.Contains(err.Error(), `no access to volume "shared"`)
	s.Contains(err.Error(), "gmountie ls host:9449")
}

func (s *ClientErrSuite) TestVolumeNotFound() {
	err := remediate(status.Error(codes.NotFound, "no volume"), "host:9449", "shared")
	s.Contains(err.Error(), "shared")
	s.Contains(err.Error(), "gmountie ls")
}

func (s *ClientErrSuite) TestNilPassesThrough() {
	s.NoError(remediate(nil, "host:9449", "shared"))
}

// TestPlainErrorPassesThrough verifies the auto-resolve guidance errors (a plain
// non-gRPC, non-unreachable error) reach the user verbatim — remediate must not
// bury "pass --volume: photos, music" under an "unreachable" prefix. The empty
// volume passed here mirrors the multi-volume call site where volumeName is "".
func (s *ClientErrSuite) TestPlainErrorPassesThrough() {
	err := remediate(errors.New("multiple volumes available, pass --volume: photos, music"), "host:9449", "")
	s.Equal("multiple volumes available, pass --volume: photos, music", err.Error())
}

// TestUnreachableShowsRootCauseOnly: the nested gRPC wrapping is stripped.
func (s *ClientErrSuite) TestUnreachableShowsRootCauseOnly() {
	err := remediate(status.Error(codes.Unavailable,
		`connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:1: connect: connection refused"`),
		"127.0.0.1:1", "")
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
			`connection error: desc = "transport: authentication handshake failed: `+cause+`"`), "h:9449", "")
		s.Contains(err.Error(), want, cause)
		s.NotContains(err.Error(), "unreachable", cause)
		s.Contains(err.Error(), cause)
	}
}
