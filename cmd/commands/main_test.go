package commands

import (
	"os"
	"path/filepath"
	"testing"
)

// TestMain keeps the tests away from the developer's own files: the commands read
// ~/.config/gmountie/client.yaml when it exists, and list and write the state of
// mounts.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "gmountie-commands-test-*")
	if err != nil {
		panic(err)
	}
	for _, name := range []string{"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME"} {
		if err := os.Setenv(name, filepath.Join(dir, name)); err != nil {
			panic(err)
		}
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
