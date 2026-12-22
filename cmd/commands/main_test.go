package commands

import (
	"os"
	"testing"
)

// TestMain keeps the tests away from the developer's own config: the client
// commands read ~/.config/gmountie/client.yaml when it exists.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "gmountie-commands-test-*")
	if err != nil {
		panic(err)
	}
	if err := os.Setenv("XDG_CONFIG_HOME", dir); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
