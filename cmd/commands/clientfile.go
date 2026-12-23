package commands

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	clientconfig "go.gmountie.dev/gmountie/pkg/client/config"
	commonconfig "go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/utils/log"

	"github.com/spf13/viper"
	"go.uber.org/zap"
)

// loadClientFile returns the client config file selected on the command line
// (--profile, --config), or the default client.yaml when neither is given and
// it exists. path is "" when no file was read; explicit reports a file the user
// named.
func loadClientFile() (v *viper.Viper, path string, explicit bool, err error) {
	path, err = resolveProfilePath()
	if err != nil {
		return nil, "", false, err
	}
	if path == "" {
		path = configFile
	}
	explicit = path != ""
	if !explicit {
		path = commonconfig.GetDefaultConfigPath(commonconfig.DefaultClientConfigFileName)
	}
	v, err = readClientFile(path)
	if !explicit && errors.Is(err, fs.ErrNotExist) {
		return viper.New(), "", false, nil
	}
	return v, path, explicit, err
}

// readClientFile reads and checks one client config file.
func readClientFile(path string) (*viper.Viper, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}
	if err := clientconfig.CheckFile(string(data)); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	v := viper.New()
	v.SetConfigType("yaml")
	if err := v.ReadConfig(strings.NewReader(string(data))); err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", path, err)
	}
	if fi, err := os.Stat(path); err == nil && fi.Mode().Perm()&0o077 != 0 &&
		(v.GetString("auth.password") != "" || v.GetString("server.tls.key_pem") != "") {
		log.Log.Warn("other users of this machine can read the secret in the config file; run chmod 600 on it",
			zap.String("file", path))
	}
	return v, nil
}

// forServer returns v for a connection to host. The default client.yaml is read
// without being asked for, so its login, certificates and mount must not reach a
// server it does not name: for another host those sections are dropped and only
// the general settings (cache, rpc, fuse, log, ...) stay.
func forServer(v *viper.Viper, host string) *viper.Viper {
	named := v.GetString("server.address")
	if named == "" || host == "" || strings.EqualFold(named, host) {
		return v
	}
	general := v.AllSettings()
	for _, section := range []string{"server", "auth", "mount", "renew"} {
		delete(general, section)
	}
	out := viper.New()
	_ = out.MergeConfigMap(general) // only fails on keys of the wrong shape, checked already
	return out
}
