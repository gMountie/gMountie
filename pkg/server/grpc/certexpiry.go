package grpc

import (
	"net"
	"time"

	"google.golang.org/grpc/credentials"
)

// CloseOnCertExpiry wraps the server's TLS credentials so that a connection ends
// when the client certificate it logged in with does. TLS checks the dates only
// in the handshake, and a mount keeps its connections for weeks. A client whose
// certificate was renewed reconnects with the new one; its session goes on.
func CloseOnCertExpiry(creds credentials.TransportCredentials) credentials.TransportCredentials {
	return certExpiryCreds{creds}
}

type certExpiryCreds struct {
	credentials.TransportCredentials
}

func (c certExpiryCreds) Clone() credentials.TransportCredentials {
	return certExpiryCreds{c.TransportCredentials.Clone()}
}

func (c certExpiryCreds) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ServerHandshake(raw)
	if err != nil {
		return conn, info, err
	}
	ti, ok := info.(credentials.TLSInfo)
	if !ok || len(ti.State.VerifiedChains) == 0 || len(ti.State.VerifiedChains[0]) == 0 {
		return conn, info, nil // no client certificate
	}
	// The chain ends with whichever of its certificates ends first.
	expiry := ti.State.VerifiedChains[0][0].NotAfter
	for _, cert := range ti.State.VerifiedChains[0] {
		if cert.NotAfter.Before(expiry) {
			expiry = cert.NotAfter
		}
	}
	timer := time.AfterFunc(time.Until(expiry), func() { _ = conn.Close() })
	return &expiringConn{Conn: conn, timer: timer}, info, nil
}

// expiringConn stops the timer with the connection, or closed connections would
// be held until their certificate expires.
type expiringConn struct {
	net.Conn
	timer *time.Timer
}

func (c *expiringConn) Close() error {
	c.timer.Stop()
	return c.Conn.Close()
}
