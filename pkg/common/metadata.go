package common

const (
	// The -bin suffix makes gRPC base64-encode the value on the wire: plain
	// metadata may only hold printable ASCII, so a password like "καλημέρα"
	// could never log in.
	MetadataAuthBasicUsername = "auth-basic-username-bin"
	MetadataAuthBasicPassword = "auth-basic-password-bin"

	// MetadataSessionID carries the server-assigned session id on every
	// outgoing client RPC after the handshake. The AuthInterceptor uses it
	// to skip argon2 for already-authenticated sessions.
	MetadataSessionID = "session-id"
)
