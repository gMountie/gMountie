package config

import (
	"github.com/pkg/errors"
	"github.com/spf13/viper"
)

type MappingMode string

const (
	MappingModeSquash      MappingMode = "squash"
	MappingModeStatic      MappingMode = "static"
	MappingModeSystem      MappingMode = "system"
	MappingModePassthrough MappingMode = "passthrough"
)

// StaticUser is one principal's identity in a `static` mapping table.
type StaticUser struct {
	Uid    uint32   `mapstructure:"uid"`
	Gid    uint32   `mapstructure:"gid"`
	Groups []string `mapstructure:"groups"`
	Caps   []string `mapstructure:"caps"` // dac_read_search / dac_override (see identity-and-permissions.md)
}

// MappingConfig declares how a volume maps the authenticated principal to a
// server-side identity. See docs/design/identity-and-permissions.md §2.
type MappingConfig struct {
	Mode MappingMode `mapstructure:"mode" validate:"required,oneof=squash static system passthrough"`

	// squash:
	Uid uint32 `mapstructure:"uid"`
	Gid uint32 `mapstructure:"gid"`

	// static:
	Users  map[string]StaticUser `mapstructure:"users"`
	Groups map[string]uint32     `mapstructure:"groups"`

	// passthrough:
	RootSquash *bool  `mapstructure:"root_squash"` // nil => default true
	AnonUid    uint32 `mapstructure:"anon_uid"`

	// system:
	AdminGroups map[string][]string `mapstructure:"admin_groups"` // cap name -> server-side group names

	// AllowRoot permits a squash or static mapping to uid/gid 0. On a server
	// running as root, a root-mapped principal keeps every capability on the
	// volume (bypasses permissions, chowns, can plant setuid-root binaries),
	// so it must be an explicit opt-in.
	AllowRoot bool `mapstructure:"allow_root"`
}

// NobodyID is the default squash target (the conventional "nobody" uid/gid).
const NobodyID uint32 = 65534

// validateRoot rejects squash/static mappings that resolve to uid or gid 0
// unless AllowRoot is set.
func (m MappingConfig) validateRoot() error {
	if m.AllowRoot {
		return nil
	}
	switch m.Mode {
	case MappingModeSquash:
		if m.Uid == 0 || m.Gid == 0 {
			return errors.New("squash mapping to uid/gid 0 gives every client root on the volume; set `allow_root: true` to mean it")
		}
	case MappingModeStatic:
		for name, u := range m.Users {
			if u.Uid == 0 || u.Gid == 0 {
				return errors.Errorf("static mapping maps user %q to uid/gid 0 (an omitted uid/gid defaults to 0); set both explicitly, or `allow_root: true` to mean it", name)
			}
		}
	}
	return nil
}

type VolumeConfig struct {
	Name string `validate:"required"`
	Path string `validate:"required"`
	// No `required` tag: a struct-value field is never the zero value at
	// validate time, so it would be a no-op. The validator recurses into
	// MappingConfig automatically, enforcing Mode's `oneof`.
	Mapping MappingConfig
}

// NewVolumeConfig creates a new VolumeConfig with defaults. An absent or empty
// `mapping` block defaults to squash to nobody (65534) — the safe default; a
// squash block without uid/gid defaults them to nobody too. Mapping to root
// requires `allow_root: true`. A mapping block that fails to unmarshal is a
// hard error: this is the identity-enforcement config — a partially-decoded
// block (type-mismatched uid, mis-indented users table) could otherwise
// validate and serve the volume with silently-wrong identity mapping.
func NewVolumeConfig(v *viper.Viper) (*VolumeConfig, error) {
	m := MappingConfig{Mode: MappingModeSquash, Uid: NobodyID, Gid: NobodyID}
	if sub := v.Sub("mapping"); sub != nil {
		if err := sub.Unmarshal(&m); err != nil {
			return nil, errors.Wrap(err, "parse mapping block")
		}
		if m.Mode == "" {
			m.Mode = MappingModeSquash
		}
	}
	if err := m.validateRoot(); err != nil {
		return nil, errors.Wrapf(err, "volume %q", v.GetString("name"))
	}
	return &VolumeConfig{
		Name:    v.GetString("name"),
		Path:    v.GetString("path"),
		Mapping: m,
	}, nil
}
