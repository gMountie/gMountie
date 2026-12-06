package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/adrg/xdg"
)

const (
	DefaultConfigDirName        = "gmountie"
	DefaultServerConfigFileName = "server.yaml"
	DefaultClientConfigFileName = "client.yaml"
	DefaultMountDirName         = "gMountie"
)

// XDGDirs is a snapshot of the XDG base directories.
type XDGDirs struct {
	Home, ConfigHome, DataHome, StateHome, CacheHome string
}

var xdgMu sync.Mutex

// XDG re-reads the XDG base directories from the environment ($XDG_*_HOME,
// $HOME may change after package init — tests set them per case) and returns
// a snapshot. xdg.Reload rewrites the xdg package's globals, so every read of
// them goes through here: concurrent reloads and reads (a mount's heartbeat
// writing its state file while another goroutine resolves a path) were a
// data race.
func XDG() XDGDirs {
	xdgMu.Lock()
	defer xdgMu.Unlock()
	xdg.Reload()
	return XDGDirs{
		Home: xdg.Home, ConfigHome: xdg.ConfigHome, DataHome: xdg.DataHome,
		StateHome: xdg.StateHome, CacheHome: xdg.CacheHome,
	}
}

// GetDefaultConfigPath returns the default config file path based on the OS
func GetDefaultConfigPath(configName string) string {
	configDir := GetDefaultConfigDir()
	return filepath.Join(configDir, configName)
}

// GetDefaultConfigDir returns the default config directory for Linux
func GetDefaultConfigDir() string {
	return filepath.Join(XDG().ConfigHome, DefaultConfigDirName)
}

// EnsureConfigDir creates the config directory if it doesn't exist
func EnsureConfigDir() error {
	configDir := GetDefaultConfigDir()
	return os.MkdirAll(configDir, 0755)
}

// WriteDefaultConfig writes the default config to the default location
func WriteDefaultConfig(configName, content string) error {
	configPath := GetDefaultConfigPath(configName)
	return os.WriteFile(configPath, []byte(content), 0600)
}

// GetDefaultMountPath returns the default mount path
func GetDefaultMountPath() string {
	return filepath.Join(XDG().Home, DefaultMountDirName)
}

// EnsureMountDir creates the mount directory if it doesn't exist
func EnsureMountDir() error {
	mountPath := GetDefaultMountPath()
	return os.MkdirAll(mountPath, 0755)
}

// ProfilesDirName is the subdirectory under the config dir holding named
// client-config profiles.
const ProfilesDirName = "profiles"

// profileNameRe constrains a profile name to safe characters so it can only
// resolve to a file inside the profiles directory (no separators, no "..").
var profileNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ValidateProfileName rejects names that are empty, contain a path separator or
// other unsafe character, or are "." / "..".
func ValidateProfileName(name string) error {
	if name == "." || name == ".." || !profileNameRe.MatchString(name) {
		return fmt.Errorf("invalid profile name %q: use only letters, digits, '.', '_' and '-'", name)
	}
	return nil
}

// GetProfilesDir returns the directory holding profile config files.
func GetProfilesDir() string {
	return filepath.Join(GetDefaultConfigDir(), ProfilesDirName)
}

// GetProfilePath returns the config file path for a named profile. The name is
// assumed already validated by ValidateProfileName.
func GetProfilePath(name string) string {
	return filepath.Join(GetProfilesDir(), name+".yaml")
}

// ListProfileNames returns the sorted names (without the .yaml extension) of the
// profiles in GetProfilesDir(). A missing directory yields an empty list.
func ListProfileNames() ([]string, error) {
	entries, err := os.ReadDir(GetProfilesDir())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if n, ok := strings.CutSuffix(e.Name(), ".yaml"); ok {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	return names, nil
}
