package io

import (
	"testing"

	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

// plainFS exposes only vfs.FileSystem, hiding the confined loopback's
// optional interfaces (ReadDirPlus, PathSyncer, RenameFlags, ...), so tests
// can check how wrappers behave over a file system that lacks them.
type plainFS struct{ vfs.FileSystem }

// newPlainLoopback returns a loopback file system over dir with no optional
// interfaces.
func newPlainLoopback(t *testing.T, dir string) vfs.FileSystem {
	t.Helper()
	c, err := NewConfinedLoopbackFileSystem(dir)
	if err != nil {
		t.Fatalf("confined loopback over %s: %v", dir, err)
	}
	return plainFS{c}
}
