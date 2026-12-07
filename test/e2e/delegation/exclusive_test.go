package delegation

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// ExclusivePolicySuite covers server.delegation.policy=exclusive: write
// delegations are granted only to a sole writer. Every real mount holds one
// Subscribe stream per volume; the server's grant gate refuses grants while a
// DIFFERENT session is subscribed to the volume.
type ExclusivePolicySuite struct {
	suite.Suite
	tc      *utils.AppTestingContext
	srcDir  string
	volName string
}

func (s *ExclusivePolicySuite) SetupSuite() {
	s.srcDir = s.T().TempDir()
	s.volName = "exvol"
	tc, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("user", "pass"),
		utils.WithExistingVolume(s.volName, s.srcDir),
		utils.WithSessionGracePeriod(5*time.Second),
		utils.WithDelegationPolicy(serverconfig.DelegationPolicyExclusive),
		withRecallStreamCounter(),
	)
	s.Require().NoError(err)
	s.Require().NoError(tc.Start())
	s.tc = tc
}

func (s *ExclusivePolicySuite) TearDownSuite() {
	if s.tc != nil {
		_ = s.tc.Close()
	}
}

// subscribe opens cs's Subscribe stream on the volume (what a mount does) and
// waits for the server's immediate heartbeat, which proves the subscription is
// registered. The returned func cancels it.
func (s *ExclusivePolicySuite) subscribe(cs *clientStack) func() {
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := cs.cl.Fs().Subscribe(ctx, &proto.SubscribeRequest{Volume: s.volName}, grpc.WaitForReady(true))
	s.Require().NoError(err)
	ev, err := stream.Recv()
	s.Require().NoError(err)
	s.Require().Equal(proto.SubscribeEvent_HEARTBEAT, ev.GetKind())
	return cancel
}

func (s *ExclusivePolicySuite) TestSecondMountRecallsAndBlocksGrants() {
	r := s.Require()
	r.NoError(os.Mkdir(s.srcDir+"/w", 0o755))

	csA := newStack(s.T(), s.tc, "user", "pass", s.volName)
	defer csA.Close()
	unsubA := s.subscribe(csA)
	defer unsubA()

	// Alone on the volume: A is granted.
	csA.mgr.Record("w/seed1")
	csA.mgr.Record("w/seed2")
	r.Eventually(func() bool {
		st, _ := csA.MkdirFresh(bg(), "w")
		return st == proto.FsError_FS_OK && csA.mgr.IsDelegated("w")
	}, 5*time.Second, 20*time.Millisecond, "sole writer must be granted")

	// B mounts (subscribes) and touches the subtree: A is recalled.
	csB := newStack(s.T(), s.tc, "user", "pass", s.volName)
	defer csB.Close()
	unsubB := s.subscribe(csB)
	var bSeq int
	r.Eventually(func() bool {
		bSeq++
		_, st := csB.be.Mkdir(bg(), fmt.Sprintf("w/from-b-%d", bSeq), 0o755)
		return st == proto.FsError_FS_OK
	}, 5*time.Second, 50*time.Millisecond)
	r.Eventually(func() bool { return !csA.mgr.IsDelegated("w") }, 5*time.Second, 20*time.Millisecond,
		"the holder must be recalled when a second mount contends")

	// While B is mounted, A is not re-granted, however often it asks.
	for i := 0; i < 10; i++ {
		st, _ := csA.MkdirFresh(bg(), "w")
		r.Equal(proto.FsError_FS_OK, st)
	}
	r.False(csA.mgr.IsDelegated("w"), "no grant while another session is mounted")

	// B unmounts: A is alone again and gets the grant back.
	unsubB()
	r.Eventually(func() bool {
		st, _ := csA.MkdirFresh(bg(), "w")
		return st == proto.FsError_FS_OK && csA.mgr.IsDelegated("w")
	}, 10*time.Second, 50*time.Millisecond, "grant returns once the other mount is gone")
}

// TestNoGrantWhileAnotherMountIsIdle isolates the grant gate from the recall
// cooldown: B is mounted but has never written (no recall, no cooldown), so
// only the exclusive gate can refuse A's grant. Under "subtree" A would be
// granted immediately.
func (s *ExclusivePolicySuite) TestNoGrantWhileAnotherMountIsIdle() {
	r := s.Require()
	r.NoError(os.Mkdir(s.srcDir+"/idle", 0o755))

	csB := newStack(s.T(), s.tc, "user", "pass", s.volName)
	defer csB.Close()
	unsubB := s.subscribe(csB) // mounted, idle

	csA := newStack(s.T(), s.tc, "user", "pass", s.volName)
	defer csA.Close()
	unsubA := s.subscribe(csA)
	defer unsubA()
	csA.mgr.Record("idle/seed1")
	csA.mgr.Record("idle/seed2")
	for i := 0; i < 10; i++ {
		_, st := csA.be.Mkdir(bg(), fmt.Sprintf("idle/a-%d", i), 0o755)
		r.Equal(proto.FsError_FS_OK, st)
	}
	r.False(csA.mgr.IsDelegated("idle"), "no grant while another mount is attached")

	unsubB()
	var n int
	r.Eventually(func() bool {
		n++
		_, st := csA.be.Mkdir(bg(), fmt.Sprintf("idle/a-late-%d", n), 0o755)
		return st == proto.FsError_FS_OK && csA.mgr.IsDelegated("idle")
	}, 10*time.Second, 50*time.Millisecond, "granted once A is the only mount")
}

func TestExclusivePolicySuite(t *testing.T) {
	suite.Run(t, new(ExclusivePolicySuite))
}
