package torture

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"

	"google.golang.org/grpc"
)

// lateEvents makes the news of a change arrive after the change.
func lateEvents(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if strings.HasSuffix(info.FullMethod, "/Subscribe") {
		ss = lateStream{ss}
	}
	return handler(srv, ss)
}

type lateStream struct{ grpc.ServerStream }

func (l lateStream) SendMsg(m any) error {
	time.Sleep(50 * time.Millisecond)
	return l.ServerStream.SendMsg(m)
}

// TestOpenShowsTheWholeFile: another client has just rewritten a longer file,
// and the news of it is still on the way. Whoever opens it now gets the old
// contents or the new ones, but not the new ones cut off at the old size: the
// kernel cuts what it reads at the size it was told last.
func (s *TortureSuite) TestOpenShowsTheWholeFile() {
	for name, cached := range map[string]bool{"cache": true, "no cache": false} {
		s.Run(name, func() {
			r := s.Require()
			e := s.newEnv(serverconfig.DelegationPolicyOff, utils.WithServerStreamInterceptors(lateEvents))
			cache := s.cacheCfg()
			cache.Enabled = cached
			sib, err := e.ctx.NewSiblingClient(&cache)
			r.NoError(err)
			v := utils.NewTestVolumeWithExistingSrc(s.T(), e.volume, e.src)
			r.NoError(sib.SingleVolumeMounter.Mount(e.volume, v.GetMountPath()))
			s.T().Cleanup(func() {
				_ = sib.SingleVolumeMounter.Unmount(e.volume)
				_ = sib.Close()
			})
			w, err := os.Create(filepath.Join(e.first.root, "f"))
			r.NoError(err)
			defer func() { _ = w.Close() }()
			reader := filepath.Join(v.GetMountPath(), "f")
			var old []byte
			cut, stale := 0, 0
			for i := range 50 {
				now := bytes.Repeat([]byte{byte('a' + i%26)}, 100*(i+1))
				_, err := w.WriteAt(now, 0)
				r.NoError(err)
				r.NoError(w.Sync())
				got, err := os.ReadFile(reader)
				r.NoError(err)
				switch {
				case bytes.Equal(got, now):
				case bytes.Equal(got, old):
					stale++
				default:
					cut++
				}
				r.Eventually(func() bool { // the size only: the contents must come from the server next time
					fi, err := os.Stat(reader)
					return err == nil && fi.Size() == int64(len(now))
				}, 5*time.Second, 10*time.Millisecond)
				old = now
			}
			s.T().Logf("%d of 50 reads cut, %d stale", cut, stale)
			r.Zero(cut)
		})
	}
}
