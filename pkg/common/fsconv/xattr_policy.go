package fsconv

import "strings"

// XattrWritable reports whether a client may set or remove the extended
// attribute name. The server process may run privileged and setfsuid does not
// drop capabilities, so a client must not be able to plant trusted.* or
// security.* (e.g. security.capability — file capabilities) on server-side
// files. Only namespaces a regular user could own are writable: user.* and the
// POSIX ACL pair. Reads stay unfiltered.
//
// The server enforces this; the client's write cache asks too, so that it never
// acknowledges a change the server is going to refuse.
func XattrWritable(name string) bool {
	return strings.HasPrefix(name, "user.") ||
		name == "system.posix_acl_access" ||
		name == "system.posix_acl_default"
}
