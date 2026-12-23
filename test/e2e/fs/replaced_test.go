package fs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"go.gmountie.dev/gmountie/test/e2e/utils"

	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
)

// ReplacedFileSuite opens a file that is being replaced all the time (write a
// new one, rename it onto the name) over a link where a round trip takes longer
// than the time between two replacements. The kernel looks a replaced file up
// again only once, so the second replacement used to reach the program as
// "Stale file handle".
type ReplacedFileSuite struct {
	suite.Suite
	volume *utils.TestVolume
}

func (s *ReplacedFileSuite) SetupSuite() {
	const rtt = 10 * time.Millisecond
	ctx, err := utils.NewAppTestingContext(
		utils.WithBasicAuth("test", "test"),
		utils.WithRandomTestVolume(false),
		utils.WithClientUnaryInterceptors(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, o ...grpc.CallOption) error {
			time.Sleep(rtt)
			return invoker(ctx, method, req, reply, cc, o...)
		}),
	)
	s.Require().NoError(err)
	s.Require().NoError(ctx.Start())
	s.T().Cleanup(func() { _ = ctx.Close() })
	s.volume = ctx.GetVolumes()[0]
	s.Require().NoError(ctx.MountVolumeErr(s.volume))
}

// version is the whole content of one version of the file: a read that mixes
// two versions, or cuts one at the other's size, does not parse.
func version(i int) []byte {
	line := []byte(strconv.Itoa(i) + "\n")
	return bytes.Repeat(line, 2000+i%500)
}

func (s *ReplacedFileSuite) TestOpenWhileReplaced() {
	dir := s.volume.GetSrcPath()
	replace := func(i int) error {
		tmp := filepath.Join(dir, "state.tmp")
		if err := os.WriteFile(tmp, version(i), 0o644); err != nil {
			return err
		}
		return os.Rename(tmp, filepath.Join(dir, "state"))
	}
	s.Require().NoError(replace(0))
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for i := 1; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			case <-time.After(5 * time.Millisecond):
			}
			if err := replace(i); err != nil {
				done <- err
				return
			}
		}
	}()

	const opens = 150
	failed, mixed, last := 0, 0, 0
	for range opens {
		got, err := os.ReadFile(filepath.Join(s.volume.GetMountPath(), "state"))
		if err != nil {
			failed++
			s.T().Log(err)
			continue
		}
		first, _, _ := bytes.Cut(got, []byte("\n"))
		i, err := strconv.Atoi(string(first))
		if err != nil || !bytes.Equal(got, version(i)) {
			mixed++
			s.T().Logf("%d bytes starting with %q are no version of the file", len(got), first)
			continue
		}
		s.GreaterOrEqual(i, last, "went back to an older version")
		last = i
	}
	close(stop)
	s.Require().NoError(<-done)
	s.Zero(failed, "opens that failed, of %d", opens)
	s.Zero(mixed, "reads that returned no single version, of %d", opens)
}

func TestReplacedFileSuite(t *testing.T) { suite.Run(t, new(ReplacedFileSuite)) }
