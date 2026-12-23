package config

import (
	"maps"
	"slices"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"github.com/pkg/errors"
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

// mappingSettings lists the settings each mode reads, besides `mode`.
var mappingSettings = map[MappingMode][]string{
	MappingModeSquash:      {"uid", "gid", "allow_root"},
	MappingModeStatic:      {"users", "groups", "allow_root"},
	MappingModeSystem:      {"admin_groups"},
	MappingModePassthrough: {"root_squash", "anon_uid"},
}

// capabilities a mapping can grant (see io.CapDacReadSearch, io.CapDacOverride).
var capabilities = []string{"dac_read_search", "dac_override"}

// checkNames rejects what would otherwise be ignored and leave clients with
// another identity than the file seems to say: settings of another mode, groups
// that are not declared, unknown capabilities.
func (m MappingConfig) checkNames(raw any) error {
	allowed, known := mappingSettings[m.Mode]
	if !known {
		return nil // reported by validation
	}
	if block, ok := raw.(map[string]any); ok {
		for _, key := range slices.Sorted(maps.Keys(block)) {
			if k := strings.ToLower(key); k != "mode" && block[key] != nil && !slices.Contains(allowed, k) {
				return errors.Errorf("mapping.%s has no effect with mode: %s (which uses: %s)", key, m.Mode, strings.Join(allowed, ", "))
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.Users)) {
		for _, g := range m.Users[name].Groups {
			if _, ok := m.Groups[g]; !ok {
				return errors.Errorf("mapping.users.%s: the group %q is not declared in mapping.groups", name, g)
			}
		}
		for _, c := range m.Users[name].Caps {
			if !slices.Contains(capabilities, c) {
				return errors.Errorf("mapping.users.%s: unknown capability %q (known: %s)", name, c, strings.Join(capabilities, ", "))
			}
		}
	}
	for _, c := range slices.Sorted(maps.Keys(m.AdminGroups)) {
		if !slices.Contains(capabilities, c) {
			return errors.Errorf("mapping.admin_groups: unknown capability %q (known: %s)", c, strings.Join(capabilities, ", "))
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
func NewVolumeConfig(raw map[string]any) (*VolumeConfig, error) {
	vc := &VolumeConfig{Mapping: MappingConfig{Mode: MappingModeSquash, Uid: NobodyID, Gid: NobodyID}}
	if err := mapstructure.WeakDecode(raw, vc); err != nil {
		return nil, errors.Wrap(err, "parse volume")
	}
	if vc.Mapping.Mode == "" {
		vc.Mapping.Mode = MappingModeSquash
	}
	for key, value := range raw {
		if strings.EqualFold(key, "mapping") {
			if err := vc.Mapping.checkNames(value); err != nil {
				return nil, errors.Wrapf(err, "volume %q", vc.Name)
			}
		}
	}
	if err := vc.Mapping.validateRoot(); err != nil {
		return nil, errors.Wrapf(err, "volume %q", vc.Name)
	}
	return vc, nil
}
