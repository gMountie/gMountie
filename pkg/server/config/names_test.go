package config

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/suite"
)

// NamesSuite covers settings that name other settings, and environment
// overrides, which no file check sees.
type NamesSuite struct{ suite.Suite }

func TestNamesSuite(t *testing.T) { suite.Run(t, new(NamesSuite)) }

const namesConfig = `
auth:
  type: basic
  users:
    - username: alice
      password_hash: '%s'
      volumes: [%s]
volumes:
  - name: v
    path: /tmp
    mapping:
      mode: static
      users:
        %s: {uid: 1001, gid: 1001}
`

const namesHash = "$argon2id$v=19$m=65536,t=3,p=4$Zu3uhLZjJNWQzIBQNevo3w$iqBrNtSWBuE6I7dCzQNRHZtPd/zUA8tTG3KnpyQAnew"

func (s *NamesSuite) load(volumes, mapped string) error {
	_, err := LoadConfigFromString(fmt.Sprintf(namesConfig, namesHash, volumes, mapped))
	return err
}

func (s *NamesSuite) TestStaticMappingNamesMustMatchUsers() {
	s.Require().NoError(s.load("v", "alice"))
	s.Require().ErrorContains(s.load("v", "alcie"), `user "alice" may use this volume but is missing`)
}

// TestMappingWithoutUserIsAllowed: a user is added or removed in two edits, and
// the server accepts the config between them.
func (s *NamesSuite) TestMappingWithoutUserIsAllowed() {
	cfg, err := LoadConfigFromString(fmt.Sprintf(namesConfig, namesHash, "v", "alice") +
		"        bob: {uid: 1002, gid: 1002}\n")
	s.Require().NoError(err)
	s.Equal([]string{`volume "v": mapping.users.bob: there is no such user in auth.users`}, cfg.UnusedMappings())
}

func (s *NamesSuite) TestEnvironmentValuesAreChecked() {
	for name, value := range map[string]string{
		"GMOUNTIE_SERVER_METRICS":              "yes",
		"GMOUNTIE_SERVER_PORT":                 "tcp://10.0.0.1:9449",
		"GMOUNTIE_SERVER_SESSION_GRACE_PERIOD": "60",
		"GMOUNTIE_SERVER_PPROF":                "on",
	} {
		s.Run(name, func() {
			s.T().Setenv(name, value)
			s.Require().ErrorContains(s.load("v", "alice"), name)
		})
	}
	s.T().Setenv("GMOUNTIE_SERVER_PORT", "9500")
	s.T().Setenv("GMOUNTIE_SERVER_METRICS", "")
	s.Require().NoError(s.load("v", "alice"))
}
