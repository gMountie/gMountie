package config

import (
	"testing"

	"github.com/stretchr/testify/suite"
	"gopkg.in/yaml.v3"
)

type VolumeConfigSuite struct{ suite.Suite }

func TestVolumeConfigSuite(t *testing.T) { suite.Run(t, new(VolumeConfigSuite)) }

func (s *VolumeConfigSuite) volume(doc string) map[string]any {
	var out map[string]any
	s.Require().NoError(yaml.Unmarshal([]byte(doc), &out))
	return out
}

func (s *VolumeConfigSuite) TestDefaultsToSquash() {
	v := s.volume("name: photos\npath: /srv/photos\n")
	c, err := NewVolumeConfig(v)
	s.Require().NoError(err)
	s.Equal("photos", c.Name)
	s.Equal(MappingModeSquash, c.Mapping.Mode)
}

func (s *VolumeConfigSuite) TestDefaultSquashTargetIsNobody() {
	c, err := NewVolumeConfig(s.volume("name: photos\npath: /srv/photos\n"))
	s.Require().NoError(err)
	s.Equal(NobodyID, c.Mapping.Uid)
	s.Equal(NobodyID, c.Mapping.Gid)

	c, err = NewVolumeConfig(s.volume("name: p\npath: /srv/p\nmapping:\n  mode: squash\n"))
	s.Require().NoError(err)
	s.Equal(NobodyID, c.Mapping.Uid, "squash block without uid defaults to nobody, not root")
}

// TestRootMappingRequiresOptIn: mapping clients to uid/gid 0 gives them root
// on the volume when the server runs as root, so it must be explicit.
func (s *VolumeConfigSuite) TestRootMappingRequiresOptIn() {
	_, err := NewVolumeConfig(s.volume("name: r\npath: /srv/r\nmapping:\n  mode: squash\n  uid: 0\n  gid: 0\n"))
	s.Require().Error(err)
	s.Contains(err.Error(), "allow_root")

	_, err = NewVolumeConfig(s.volume("name: r\npath: /srv/r\nmapping:\n  mode: static\n  users:\n    alice: {uid: 1001}\n"))
	s.Require().Error(err, "static user with omitted gid resolves to gid 0")

	c, err := NewVolumeConfig(s.volume("name: r\npath: /srv/r\nmapping:\n  mode: squash\n  uid: 0\n  gid: 0\n  allow_root: true\n"))
	s.Require().NoError(err)
	s.Equal(uint32(0), c.Mapping.Uid)
}

func (s *VolumeConfigSuite) TestParsesStaticTable() {
	v := s.volume(`
name: appliance
path: /srv/app
mapping:
  mode: static
  users:
    alice: {uid: 1001, gid: 1001, groups: [developers]}
  groups:
    developers: 2000
`)
	c, err := NewVolumeConfig(v)
	s.Require().NoError(err)
	s.Equal(MappingModeStatic, c.Mapping.Mode)
	s.Equal(uint32(1001), c.Mapping.Users["alice"].Uid)
	s.Equal([]string{"developers"}, c.Mapping.Users["alice"].Groups)
	s.Equal(uint32(2000), c.Mapping.Groups["developers"])
}

func (s *VolumeConfigSuite) TestParsesPassthroughRootSquash() {
	v := s.volume("name: lan\npath: /srv/lan\nmapping:\n  mode: passthrough\n  root_squash: false\n")
	c, err := NewVolumeConfig(v)
	s.Require().NoError(err)
	s.Equal(MappingModePassthrough, c.Mapping.Mode)
	s.Require().NotNil(c.Mapping.RootSquash)
	s.False(*c.Mapping.RootSquash)
}

func (s *VolumeConfigSuite) TestParsesSystemAdminGroups() {
	v := s.volume(`
name: team
path: /srv/team
mapping:
  mode: system
  admin_groups:
    dac_override: [wheel]
    dac_read_search: [backup]
`)
	c, err := NewVolumeConfig(v)
	s.Require().NoError(err)
	s.Equal(MappingModeSystem, c.Mapping.Mode)
	s.Equal([]string{"wheel"}, c.Mapping.AdminGroups["dac_override"])
	s.Equal([]string{"backup"}, c.Mapping.AdminGroups["dac_read_search"])
}

// TestMappingUnmarshalErrorSurfaces pins CQ-4: a type-mismatched mapping
// block must fail config parsing instead of silently part-decoding into a
// wrong identity mapping.
func (s *VolumeConfigSuite) TestMappingUnmarshalErrorSurfaces() {
	v := s.volume("name: bad\npath: /srv/bad\nmapping:\n  mode: squash\n  uid: alice\n")
	_, err := NewVolumeConfig(v)
	s.Require().Error(err, "non-numeric uid must fail the mapping unmarshal")
	s.Contains(err.Error(), "Mapping.uid")
}

// TestMappingMistakesAreRefused: each of these used to be ignored, leaving
// clients with another identity than the file seems to say.
func (s *VolumeConfigSuite) TestMappingMistakesAreRefused() {
	for mapping, want := range map[string]string{
		"{users: {alice: {uid: 1, gid: 1}}}":                                    "mapping.users has no effect with mode: squash",
		"{mode: static, uid: 1000, gid: 1000}":                                  "mapping.gid has no effect with mode: static",
		"{mode: system, uid: 1000}":                                             "mapping.uid has no effect with mode: system",
		"{mode: static, users: {alice: {uid: 1, gid: 1, groups: [editors]}}}":   `group "editors" is not declared`,
		"{mode: static, users: {alice: {uid: 1, gid: 1, caps: [dac_overide]}}}": `unknown capability "dac_overide"`,
		"{mode: system, admin_groups: {dac_all: [wheel]}}":                      `unknown capability "dac_all"`,
	} {
		_, err := NewVolumeConfig(s.volume("name: v\npath: /srv/v\nmapping: " + mapping + "\n"))
		s.Require().ErrorContains(err, want, mapping)
	}
}
