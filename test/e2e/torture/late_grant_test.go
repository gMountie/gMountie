package torture

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"go.gmountie.dev/gmountie/pkg/proto"
	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"google.golang.org/grpc"
)

// TestLateGrantIsNotUsed: the reply that gives a client the right to cache
// writes arrives (e.g. sent again after a reconnect) when another client has
// taken that right already. Whoever trusts such a reply keeps its writes to
// itself, loses them at the next flush, and no longer sees the other's changes.
func (s *TortureSuite) TestLateGrantIsNotUsed() {
	r := s.Require()
	granted, release := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	hold := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoker(ctx, method, req, reply, cc, opts...)
		if g, ok := reply.(interface{ GetGrant() *proto.DelegationGrant }); ok && err == nil && g.GetGrant().GetGrantedRoot() != "" && held.CompareAndSwap(false, true) {
			close(granted)
			<-release
		}
		return err
	}
	e := s.newEnv(serverconfig.DelegationPolicySubtree, utils.WithClientUnaryInterceptors(hold))
	b, _ := s.addMount(e, "B")

	done := make(chan error, 1)
	go func() {
		for i := 0; ; i++ { // the first change that is granted waits in hold
			err := os.Mkdir(filepath.Join(e.first.root, fmt.Sprintf("a%d", i)), 0o755)
			select {
			case <-granted:
				done <- err
				return
			default:
			}
			if err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case <-granted:
	case <-time.After(10 * time.Second):
		r.Fail("never granted")
	}
	r.NoError(os.Mkdir(filepath.Join(b.root, "b1"), 0o755)) // takes the right away
	close(release)
	r.NoError(<-done)

	r.NoError(os.WriteFile(filepath.Join(e.first.root, "mine"), []byte("x"), 0o644))
	r.NoError(os.Mkdir(filepath.Join(b.root, "b2"), 0o755))
	r.Eventually(func() bool {
		_, err := os.Stat(filepath.Join(e.first.root, "b2"))
		return err == nil
	}, 5*time.Second, 20*time.Millisecond, "A does not see what B made")
	r.Eventually(func() bool {
		_, err := os.Stat(filepath.Join(e.src, "mine"))
		return err == nil
	}, 5*time.Second, 20*time.Millisecond, "A's file never reached the server")
}
