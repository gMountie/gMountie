package service

import (
	"testing"

	"go.gmountie.dev/gmountie/pkg/server/config"

	"github.com/stretchr/testify/suite"
)

type PassthroughSuite struct{ suite.Suite }

func TestPassthroughSuite(t *testing.T) { suite.Run(t, new(PassthroughSuite)) }

// TestRootSquashCoversTheGroup: gid 0 opens root-group files, so root_squash
// maps it even when the claimed uid is an ordinary one.
func (s *PassthroughSuite) TestRootSquashCoversTheGroup() {
	off := false
	for _, tc := range []struct {
		mapping          config.MappingConfig
		uid, gid         uint32
		wantUID, wantGID uint32
	}{
		{config.MappingConfig{}, 0, 0, 65534, 65534},
		{config.MappingConfig{}, 1000, 0, 1000, 65534},
		{config.MappingConfig{}, 1000, 1000, 1000, 1000},
		{config.MappingConfig{AnonUid: 99}, 0, 50, 99, 50},
		{config.MappingConfig{RootSquash: &off}, 0, 0, 0, 0},
	} {
		id := passthroughIdentity(tc.mapping, &Caller{Uid: tc.uid, Gid: tc.gid})
		s.Equal([]uint32{tc.wantUID, tc.wantGID}, []uint32{id.Uid, id.Gid})
		s.Equal([]uint32{tc.wantGID}, id.Gids)
	}
}
