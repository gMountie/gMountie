package commands

import (
	"errors"
	"fmt"
	"strings"

	"go.gmountie.dev/gmountie/pkg"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// remediate turns a client-side error into one actionable line: what failed,
// the likely fix, and the root cause — without the nested gRPC wrapping
// ("rpc error: code = … desc = connection error: desc = \"transport: …\"").
// addr is the server endpoint, volume the target volume (may be ""), user the
// name the command logged in with (may be ""), so that suggested commands work
// when copied.
func remediate(err error, addr, volume, user string) error {
	if err == nil {
		return nil
	}
	login := addr
	if user != "" {
		login = user + "@" + addr
	}
	cause := rootCause(err)
	if isTLSFailure(cause) {
		return tlsRemediation(addr, cause)
	}
	switch status.Code(err) {
	case codes.Unauthenticated:
		// Every request to log in carries a name, so a server that finds none
		// expects it in another place: it is from another release.
		if strings.Contains(cause, "user or password is not provided") {
			if user == "" {
				return fmt.Errorf("%s wants a username and password, but this client logs in with a certificate "+
					"(auth.type: mtls) — use auth.type: basic with the name and password the server's admin gave you", addr)
			}
			return fmt.Errorf("%s did not understand the login — it probably runs another version than this client (%s). "+
				"Run `gmountie version` on both machines and install the same release", addr, pkg.GetBuildInfo().Version)
		}
		return fmt.Errorf("login refused by %s — check the username and password: %s", addr, cause)
	case codes.ResourceExhausted:
		if strings.Contains(cause, "too many mounts for this user") {
			return fmt.Errorf("%s refused another mount: your user has as many as the server allows — unmount one "+
				"(`gmountie status` lists those on this machine), or ask the server's admin to raise server.session.max_per_user", addr)
		}
	case codes.PermissionDenied:
		if volume == "" {
			return fmt.Errorf("access denied by %s: %s", addr, cause)
		}
		return fmt.Errorf("no access to volume %q on %s — check its name (`gmountie ls %s` lists yours), "+
			"or ask the server's admin to add it to your user: %s", volume, addr, login, cause)
	case codes.NotFound:
		return fmt.Errorf("volume %q not found on %s — run `gmountie ls %s` to list the available volumes",
			volume, addr, login)
	}
	if isUnreachable(err) {
		return fmt.Errorf("server unreachable at %s — check the address/port, the firewall, and that "+
			"`gmountie serve` is running: %s", addr, cause)
	}
	return err
}

// refusesClientCert reports whether cause is the server's alert about the
// client's certificate, or about its absence.
func refusesClientCert(cause string) bool {
	low := strings.ToLower(cause)
	return strings.Contains(low, "remote error: tls:") && strings.Contains(low, "certificate")
}

// tlsRemediation explains a failed TLS handshake by its kind.
func tlsRemediation(addr, cause string) error {
	low := strings.ToLower(cause)
	switch {
	case strings.Contains(low, "certificate required"):
		return fmt.Errorf("%s accepts only clients with a certificate — set auth.type: mtls and server.tls.cert_file "+
			"and key_file to the certificate its admin gave you: %s", addr, cause)
	case refusesClientCert(cause):
		return fmt.Errorf("%s did not accept the client certificate (server.tls.cert_file) — check that it has not "+
			"expired and is signed by the CA the server trusts: %s", addr, cause)
	case strings.Contains(low, "fingerprint changed"):
		return fmt.Errorf("the TLS certificate of %s changed since it was first trusted — if the server "+
			"was reinstalled or its certificate rotated, confirm the new fingerprint with `gmountie fingerprint` "+
			"on the server, then remove the old entry as the message says; otherwise do NOT connect: %s", addr, cause)
	case strings.Contains(low, "unknown authority"), strings.Contains(low, "self-signed"),
		strings.Contains(low, "self signed"):
		return fmt.Errorf("the TLS certificate of %s is not signed by a trusted CA — for a self-signed "+
			"server use server.tls.verify: auto (the default) or tofu, or pin it with "+
			"server.tls.expected_fingerprint (`gmountie fingerprint` on the server prints it): %s", addr, cause)
	case strings.Contains(low, "valid for"), strings.Contains(low, "not valid for any names"):
		return fmt.Errorf("the TLS certificate of %s does not match the address you used — connect by a name "+
			"the certificate lists, or set server.tls.server_name: %s", addr, cause)
	case strings.Contains(low, "first record does not look like a tls handshake"):
		return fmt.Errorf("%s is not speaking TLS — is it a gMountie server with TLS disabled, or a different "+
			"service on that port?: %s", addr, cause)
	default:
		return fmt.Errorf("TLS handshake with %s failed — check server.tls in the client config: %s", addr, cause)
	}
}

// isTLSFailure reports whether cause is a TLS handshake/verification failure
// (grpc-go reports those as Unavailable, so they used to read "unreachable —
// check the firewall").
func isTLSFailure(cause string) bool {
	low := strings.ToLower(cause)
	for _, frag := range []string{"x509:", "tls:", "authentication handshake failed", "fingerprint changed",
		"certificate", "first record does not look like a tls handshake"} {
		if strings.Contains(low, frag) {
			return true
		}
	}
	return false
}

// rootCause strips the gRPC status / transport wrapping off err's message.
func rootCause(err error) string {
	msg := err.Error()
	// Not status.FromError: for a wrapped error it returns the whole text.
	var se interface{ GRPCStatus() *status.Status }
	if errors.As(err, &se) {
		msg = se.GRPCStatus().Message()
	}
	msg = strings.TrimPrefix(msg, "connection error: desc = ")
	// Only a quote that belongs to the wrapping: the message may end in its own.
	if quoted, ok := strings.CutPrefix(msg, "\""); ok {
		msg = strings.TrimSuffix(quoted, "\"")
	}
	for _, p := range []string{
		"transport: Error while dialing: ",
		"transport: authentication handshake failed: ",
	} {
		msg = strings.TrimPrefix(msg, p)
	}
	return msg
}

func isUnreachable(err error) bool {
	if status.Code(err) == codes.Unavailable {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, frag := range []string{"connection refused", "no route to host", "i/o timeout", "no such host"} {
		if strings.Contains(msg, frag) {
			return true
		}
	}
	return false
}
