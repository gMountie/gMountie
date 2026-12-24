package api

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server"
	"go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// StartSuite runs server.Start from a config file, as `gmountie serve` does. The
// other suites build the server in the harness, with TLS of their own, so they
// can't tell whether Start applies these settings.
type StartSuite struct {
	suite.Suite
	dir     string
	ca      *utils.TestCA
	addr    string
	opsAddr string
	umask   int
}

func TestStartSuite(t *testing.T) { suite.Run(t, new(StartSuite)) }

func (s *StartSuite) SetupTest() {
	s.T().Setenv("XDG_STATE_HOME", s.T().TempDir())
	s.dir = s.T().TempDir()
	s.umask = syscall.Umask(0) // Start clears it for the whole process
	syscall.Umask(s.umask)

	ca, err := utils.GenerateTestCA()
	s.Require().NoError(err)
	s.ca = ca
	s.write("ca.crt", ca.CACertPEM)
	s.write("server.crt", ca.ServerCert)
	s.write("server.key", ca.ServerKey)
	s.addr, s.opsAddr = s.freeAddr(), s.freeAddr()
}

func (s *StartSuite) TearDownTest() { syscall.Umask(s.umask) }

func (s *StartSuite) write(name string, data []byte) {
	s.Require().NoError(os.WriteFile(filepath.Join(s.dir, name), data, 0o600))
}

func (s *StartSuite) freeAddr() string {
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	s.Require().NoError(err)
	defer lis.Close()
	return lis.Addr().String()
}

// writeConfig writes the config file with these certificates revoked. extra goes
// into the server section.
func (s *StartSuite) writeConfig(extra string, revoked ...tls.Certificate) {
	serials := make([]string, 0, len(revoked))
	for _, c := range revoked {
		serials = append(serials, fmt.Sprintf("%q", c.Leaf.SerialNumber.Text(16)))
	}
	_, port, err := net.SplitHostPort(s.addr)
	s.Require().NoError(err)
	s.write("server.yaml", fmt.Appendf(nil, `
server:
  address: 127.0.0.1
  port: %s
  ops: {addr: %q}
  tls: {cert_file: %[3]s/server.crt, key_file: %[3]s/server.key, client_ca_file: %[3]s/ca.crt}
%s
auth:
  type: mtls
  default_allow: true
  revoked_serials: [%s]
  users: [{username: alice}, {username: bob}]
volumes:
  - {name: data, path: %[3]s}
`, port, s.opsAddr, s.dir, extra, strings.Join(serials, ", ")))
}

// start runs the server until the test ends.
func (s *StartSuite) start() {
	cfg, err := config.ReloadFromFile(filepath.Join(s.dir, "server.yaml"))
	s.Require().NoError(err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx, cfg) }()
	s.T().Cleanup(func() {
		cancel()
		s.NoError(<-done)
	})
	s.Require().Eventually(func() bool {
		for _, addr := range []string{s.addr, s.opsAddr} {
			c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return false
			}
			_ = c.Close()
		}
		return true
	}, 5*time.Second, 10*time.Millisecond, "the server did not start")
}

func (s *StartSuite) client(cn string, validFor time.Duration) tls.Certificate {
	cert, err := s.ca.IssueClient(cn, time.Now().Add(validFor))
	s.Require().NoError(err)
	return cert
}

func (s *StartSuite) dial(cert tls.Certificate) *grpc.ClientConn {
	conn, err := grpc.NewClient("passthrough:///"+s.addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, //nolint:gosec // the server certificate is not what this suite checks
		Certificates:       []tls.Certificate{cert},
	})))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = conn.Close() })
	return conn
}

func (s *StartSuite) login(conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := proto.NewSessionServiceClient(conn).Create(ctx, &proto.SessionCreateRequest{})
	return err
}

func (s *StartSuite) TestRevokedAtStart() {
	alice, bob := s.client("alice", time.Hour), s.client("bob", time.Hour)
	s.writeConfig("", alice)
	s.start()
	s.Equal(codes.Unavailable, status.Code(s.login(s.dial(alice))), "refused in the handshake, before any request")
	s.NoError(s.login(s.dial(bob)))
}

// TestRevokedByReload: a reload also has to reach a connection that is open.
func (s *StartSuite) TestRevokedByReload() {
	alice := s.client("alice", time.Hour)
	s.writeConfig("")
	s.start()
	open := s.dial(alice)
	s.Require().NoError(s.login(open))

	s.writeConfig("", alice)
	s.reload()
	s.Require().Error(s.login(open), "the open connection must be refused")
	s.Error(s.login(s.dial(alice)), "a new connection must be refused")
}

func (s *StartSuite) reload() {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+s.opsAddr+"/ops/acl/reload", nil)
	s.Require().NoError(err)
	res, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer res.Body.Close()
	s.Require().Equal(http.StatusOK, res.StatusCode)
}

// TestRevokedAfterRenewal: a client renews its certificate while its session goes
// on. Revoking the new one ends the session; revoking the old one only ends what
// still uses the old connection.
func (s *StartSuite) TestRevokedAfterRenewal() {
	s.writeConfig("")
	s.start()
	for _, revokeNew := range []bool{true, false} {
		was, now := s.client("alice", time.Hour), s.client("alice", time.Hour)
		before, after := proto.NewSessionServiceClient(s.dial(was)), proto.NewSessionServiceClient(s.dial(now))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		created, err := before.Create(ctx, &proto.SessionCreateRequest{})
		s.Require().NoError(err)
		resume := func(c proto.SessionServiceClient) bool {
			res, err := c.Resume(ctx, &proto.SessionResumeRequest{SessionId: created.SessionId})
			s.Require().NoError(err)
			return res.Resumed
		}
		stream, err := before.Keepalive(ctx, &proto.KeepaliveRequest{SessionId: created.SessionId})
		s.Require().NoError(err)
		s.Require().True(resume(before))
		s.Require().True(resume(after))

		if revokeNew {
			s.writeConfig("", now)
			s.reload()
			s.False(resume(before), "the session must be gone")
		} else {
			s.writeConfig("", was)
			s.reload()
			s.True(resume(after), "the renewed client goes on")
		}
		_, err = stream.Recv()
		s.Contains([]codes.Code{codes.Unauthenticated, codes.Aborted}, status.Code(err), "the stream must end at once: %v", err)
		s.NoError(ctx.Err())
	}
}

func (s *StartSuite) TestMinTLSVersion() {
	s.writeConfig("")
	s.start()
	for version, ok := range map[uint16]bool{tls.VersionTLS12: false, tls.VersionTLS13: true} {
		d := tls.Dialer{Config: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			MaxVersion:         version,
			InsecureSkipVerify: true, //nolint:gosec // see dial
			Certificates:       []tls.Certificate{s.client("alice", time.Hour)},
		}}
		conn, err := d.DialContext(context.Background(), "tcp", s.addr)
		if err == nil {
			_ = conn.Close()
		}
		s.Equal(ok, err == nil, "%s: %v", tls.VersionName(version), err)
	}
}

func (s *StartSuite) TestSessionLimitPerUser() {
	s.writeConfig("  session: {max_per_user: 1}")
	s.start()
	conn := s.dial(s.client("alice", time.Hour))
	s.Require().NoError(s.login(conn))
	s.Equal(codes.ResourceExhausted, status.Code(s.login(conn)))
	s.NoError(s.login(s.dial(s.client("bob", time.Hour))), "the limit is per user")
}

func (s *StartSuite) TestConnectionEndsWithItsCertificate() {
	s.writeConfig("")
	s.start()
	conn := s.dial(s.client("alice", 3*time.Second))
	s.Require().NoError(s.login(conn))
	s.Eventually(func() bool { return conn.GetState() != connectivity.Ready }, 10*time.Second, 50*time.Millisecond,
		"the connection outlived its certificate")
	s.Error(s.login(conn))
}
