package config

import (
	"fmt"
	"maps"
	"math/big"
	"os"
	"slices"
	"strings"

	"go.gmountie.dev/gmountie/pkg/common/config"
	"go.gmountie.dev/gmountie/pkg/common/passhash"

	"github.com/pkg/errors"
)

// AllVolumes in a user's `volumes` list grants every volume.
const AllVolumes = "*"

// ParseSerial reads a certificate serial in any common hex format ("abcd",
// "AB:CD", "0xABCD").
func ParseSerial(s string) (*big.Int, bool) {
	clean := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(s)), "0x")
	return new(big.Int).SetString(strings.ReplaceAll(clean, ":", ""), 16)
}

// checkConsistency reports settings that parse but cannot mean what they say:
// names that refer to nothing, duplicates, credentials nobody can use. Each used
// to start a server that let in too many people, or nobody.
func (c *Config) checkConsistency() error {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	names := make([]string, 0, len(c.Volumes))
	for i, v := range c.Volumes {
		if err := config.ValidateVolumeName(v.Name); err != nil {
			add("volumes[%d]: %v", i, err)
		}
		if slices.Contains(names, v.Name) {
			add("volumes[%d]: the name %q is used twice", i, v.Name)
		}
		names = append(names, v.Name)
	}
	if len(names) == 0 {
		add("volumes: at least one volume is needed")
	}

	if auth, ok := c.Auth.(*BasicAuthConfig); ok {
		basic := auth.Type == config.AuthConfigTypeBasic
		if basic && len(auth.Users) == 0 {
			add("auth.users: at least one user is needed, or nobody can log in")
		}
		if basic && c.Server.TLS.ClientCAFile != "" {
			add("server.tls.client_ca_file: client certificates are only checked with auth.type: mtls")
		}
		for i, serial := range auth.RevokedSerials {
			if _, ok := ParseSerial(serial); !ok {
				add("auth.revoked_serials[%d]: %q is not a hexadecimal certificate serial", i, serial)
			}
		}
		seen := map[string]bool{}
		for i, u := range auth.Users {
			who := fmt.Sprintf("auth.users[%d] (%q)", i, u.Username)
			if seen[u.Username] {
				add("%s: the username is used twice", who)
			}
			seen[u.Username] = true
			if basic {
				if err := passhash.Check(u.PasswordHash); err != nil {
					add("%s: password_hash is not valid (%v); run 'gmountie genpass' and paste the output", who, err)
				}
			}
			if u.Volumes == nil && !auth.DefaultAllowed() {
				add("%s: has no `volumes` list. Name the volumes this user may use, or [\"*\"] for all of them", who)
			}
			for _, name := range u.Volumes {
				if name != AllVolumes && !slices.Contains(names, name) {
					add("%s: there is no volume named %q (volumes: %s)", who, name, strings.Join(names, ", "))
				}
			}
		}
	}

	for i, v := range c.Volumes {
		c.checkStaticUsers(fmt.Sprintf("volumes[%d] (%q)", i, v.Name), v, add)
	}

	for _, tls := range []struct{ section, cert, key string }{
		{"server.tls", c.Server.TLS.CertFile, c.Server.TLS.KeyFile},
		{"server.ops.tls", c.Server.Ops.TLS.CertFile, c.Server.Ops.TLS.KeyFile},
	} {
		if (tls.cert == "") != (tls.key == "") {
			add("%s: cert_file and key_file must be set together", tls.section)
		}
	}

	if len(problems) == 0 {
		return nil
	}
	return errors.Errorf("config error:\n  - %s", strings.Join(problems, "\n  - "))
}

// checkStaticUsers finds users who may open the volume but are missing from its
// static mapping: they would have no access. With mtls, certificates may name
// users the file does not list.
func (c *Config) checkStaticUsers(where string, v *VolumeConfig, add func(string, ...any)) {
	auth, ok := c.Auth.(*BasicAuthConfig)
	if !ok || auth.Type != config.AuthConfigTypeBasic || v.Mapping.Mode != MappingModeStatic {
		return
	}
	for _, u := range auth.Users {
		named := slices.Contains(u.Volumes, v.Name) // "*" may cover volumes this user never opens
		if _, mapped := v.Mapping.Users[u.Username]; named && !mapped {
			add("%s: user %q may use this volume but is missing from mapping.users", where, u.Username)
		}
	}
}

// UnusedMappings describes names in static mappings that no user has. They do no
// harm, and adding or removing a user takes two edits, so they are no error; but
// one may be a typo.
func (c *Config) UnusedMappings() []string {
	auth, ok := c.Auth.(*BasicAuthConfig)
	if !ok || auth.Type != config.AuthConfigTypeBasic {
		return nil
	}
	var out []string
	for _, v := range c.Volumes {
		if v.Mapping.Mode != MappingModeStatic {
			continue
		}
		for _, name := range slices.Sorted(maps.Keys(v.Mapping.Users)) {
			if !slices.ContainsFunc(auth.Users, func(u BasicAuthConfigUser) bool { return u.Username == name }) {
				out = append(out, fmt.Sprintf("volume %q: mapping.users.%s: there is no such user in auth.users", v.Name, name))
			}
		}
	}
	return out
}

// ValidateVolumePaths checks that every configured volume path exists and is a
// directory. Called at startup so misconfiguration fails fast with a clear
// message instead of surfacing as a cryptic error on the first I/O.
func (c *Config) ValidateVolumePaths() error {
	for _, v := range c.Volumes {
		info, err := os.Stat(v.Path)
		if err != nil {
			if os.IsNotExist(err) {
				return errors.Errorf("volume %q: path does not exist: %s", v.Name, v.Path)
			}
			return errors.Wrapf(err, "volume %q: stat %s", v.Name, v.Path)
		}
		if !info.IsDir() {
			return errors.Errorf("volume %q: path is not a directory: %s", v.Name, v.Path)
		}
	}
	return nil
}
