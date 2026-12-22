package mount

import (
	"path/filepath"
	"strings"
)

// CacheRoot is the directory below cachePath that holds one volume's cache and
// write log. The server is part of it, since two servers may both have a volume
// named, say, "shared".
func CacheRoot(cachePath, endpoint, volume string) string {
	server := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-':
			return r
		}
		return '_'
	}, endpoint)
	return filepath.Join(cachePath, server, volume)
}
