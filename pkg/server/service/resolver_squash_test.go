package service

import (
	"context"
	"os/exec"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/utils/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type SquashResolverSuite struct{ suite.Suite }

func TestSquashResolverSuite(t *testing.T) { suite.Run(t, new(SquashResolverSuite)) }

func (s *SquashResolverSuite) TestResolvesFixedIdentityRegardlessOfPrincipal() {
	r := NewSquashResolver(1000, 1000)
	for _, p := range []string{"alice", "bob", "anonymous"} {
		id, err := r.Resolve(p)
		s.Require().NoError(err)
		s.Equal(uint32(1000), id.Uid)
		s.Equal(uint32(1000), id.Gid)
		s.Equal([]uint32{1000}, id.Gids)
	}
}

func (s *SquashResolverSuite) TestPopulatesNamesFromRunner() {
	fake := func(_ context.Context, name string, args ...string) ([]byte, error) {
		switch {
		case name == "getent" && len(args) == 2 && args[0] == "passwd" && args[1] == "1000":
			return []byte("appuser:x:1000:1000:App:/:/usr/sbin/nologin\n"), nil
		case name == "getent" && len(args) == 2 && args[0] == "group" && args[1] == "1000":
			return []byte("appgroup:x:1000:\n"), nil
		}
		return nil, nil
	}
	r := newSquashResolverWithRunner(1000, 1000, fake, time.Second)
	id, err := r.Resolve("anyone")
	s.Require().NoError(err)
	s.Equal("appuser", id.UserName)
	s.Equal(map[uint32]string{1000: "appgroup"}, id.GroupNames)
}

// TestNameMissIsDebugButFailureWarns: a squash id with no name entry (getent
// exit status 2 — e.g. a uid that exists only as a number in a container) is
// normal: no warning every start. A broken lookup still warns.
func (s *SquashResolverSuite) TestNameMissIsDebugButFailureWarns() {
	core, logs := observer.New(zap.DebugLevel)
	saved := log.Log
	log.Log = zap.New(core)
	defer func() { log.Log = saved }()

	notFound := func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
		return exec.CommandContext(ctx, "sh", "-c", "exit 2").Output()
	}
	newSquashResolverWithRunner(5001, 5001, notFound, time.Second)
	s.Zero(logs.FilterLevelExact(zap.WarnLevel).Len(), "a missing name is not a warning")
	s.Equal(2, logs.FilterLevelExact(zap.DebugLevel).Len())

	broken := func(context.Context, string, ...string) ([]byte, error) {
		return nil, errors.New("getent: not installed")
	}
	newSquashResolverWithRunner(5001, 5001, broken, time.Second)
	s.Equal(2, logs.FilterLevelExact(zap.WarnLevel).Len(), "a failed lookup still warns")
}
