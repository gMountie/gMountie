package backend

import "strings"

// Backend paths are volume-relative and slash-separated, with no leading or
// trailing slash; "" is the mount root. Every layer derives cache keys, overlay
// keys and wire paths with these helpers, so they must agree byte-for-byte.

// JoinPath joins parent and name. The root parent "" yields name unchanged.
//
// Deliberately not path.Join: the wire path is the cache's source of truth,
// and normalisation would let one (parent, name) pair produce a key that never
// matches a Subscribe event's path. FUSE paths are already clean, so
// normalisation buys nothing.
func JoinPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "/" + name
}

// ParentPath returns the parent of p; the parent of a top-level entry and of
// the root itself is the root "".
func ParentPath(p string) string {
	if i := strings.LastIndexByte(p, '/'); i > 0 {
		return p[:i]
	}
	return ""
}

// BaseName returns the final component of p: its name in ParentPath(p)'s
// listing.
func BaseName(p string) string {
	return p[strings.LastIndexByte(p, '/')+1:]
}

// SplitPath returns (ParentPath(p), BaseName(p)).
func SplitPath(p string) (parent, name string) {
	return ParentPath(p), BaseName(p)
}
