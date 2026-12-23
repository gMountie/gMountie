package fs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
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

func (s *ReplacedFileSuite) TestOpenWhileReplaced() { s.readWhileReplaced("state", 1) }

// TestSeveralProgramsOpenWhileReplaced: one program's open must not be taken for
// the retry of another's.
func (s *ReplacedFileSuite) TestSeveralProgramsOpenWhileReplaced() { s.readWhileReplaced("shared", 6) }

func (s *ReplacedFileSuite) readWhileReplaced(name string, readers int) {
	dir := s.volume.GetSrcPath()
	replace := func(i int) error {
		tmp := filepath.Join(dir, name+".tmp")
		if err := os.WriteFile(tmp, version(i), 0o644); err != nil {
			return err
		}
		return os.Rename(tmp, filepath.Join(dir, name))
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
	var failed, mixed, older atomic.Int32
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			last := 0
			for range opens {
				got, err := os.ReadFile(filepath.Join(s.volume.GetMountPath(), name))
				if err != nil {
					failed.Add(1)
					s.T().Log(err)
					continue
				}
				first, _, _ := bytes.Cut(got, []byte("\n"))
				i, err := strconv.Atoi(string(first))
				if err != nil || !bytes.Equal(got, version(i)) {
					mixed.Add(1)
					s.T().Logf("%d bytes starting with %q are no version of the file", len(got), first)
					continue
				}
				if i < last {
					older.Add(1)
				}
				last = i
			}
		})
	}
	wg.Wait()
	close(stop)
	s.Require().NoError(<-done)
	s.Zero(failed.Load(), "opens that failed, of %d", opens)
	s.Zero(older.Load(), "reads that went back to an older version")
	s.Zero(mixed.Load(), "reads that returned no single version, of %d", opens)
}

// TestOpenFileKeepsItsIdentity: once another client deleted or replaced a file,
// what is done through a descriptor that is still open concerns that file.
func (s *ReplacedFileSuite) TestOpenFileKeepsItsIdentity() {
	for _, replaced := range []bool{false, true} {
		name := "own-" + strconv.FormatBool(replaced)
		src := filepath.Join(s.volume.GetSrcPath(), name)
		s.Require().NoError(os.WriteFile(src, []byte("mine"), 0o644))
		f, err := os.OpenFile(filepath.Join(s.volume.GetMountPath(), name), os.O_RDWR, 0)
		s.Require().NoError(err)
		if replaced {
			s.Require().NoError(os.WriteFile(src+".tmp", []byte("another file"), 0o644))
			s.Require().NoError(os.Rename(src+".tmp", src))
		} else {
			s.Require().NoError(os.Remove(src))
		}
		time.Sleep(1500 * time.Millisecond) // the kernel's own copy of the attributes expires
		s.Require().NoError(f.Chmod(0o600))
		fi, err := f.Stat()
		s.Require().NoError(err)
		s.Equal(int64(4), fi.Size())
		if replaced {
			fi, err = os.Stat(src)
			s.Require().NoError(err)
			s.Equal(os.FileMode(0o644), fi.Mode().Perm(), "the new file's mode was changed")
		}
		s.NoError(f.Close())
	}
}

func TestReplacedFileSuite(t *testing.T) { suite.Run(t, new(ReplacedFileSuite)) }
