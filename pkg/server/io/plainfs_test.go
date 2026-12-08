package io

import (
	"testing"

	"go.gmountie.dev/gmountie/pkg/server/vfs"
)

// newPlainLoopback returns the confined loopback over dir as a plain
// vfs.FileSystem.
func newPlainLoopback(t *testing.T, dir string) vfs.FileSystem {
	t.Helper()
	c, err := NewConfinedLoopbackFileSystem(dir)
	if err != nil {
		t.Fatalf("confined loopback over %s: %v", dir, err)
	}
	return c
}
