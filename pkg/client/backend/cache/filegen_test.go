package cache

import (
	"context"
	"time"

	iomocks "go.gmountie.dev/gmountie/internal/mocks/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/cache/persist"
	"go.gmountie.dev/gmountie/pkg/proto"

	"github.com/stretchr/testify/mock"
)

// The tests below change a file that is cached as "now", under a name that it
// no longer has. The invalidation by path can't know "now".

var movedFile = backend.FileID{Ino: 7, Gen: 8}

func movedAttr(size uint64) *backend.Attr {
	return &backend.Attr{Ino: 7, Gen: 8, Mode: 0o100644, Nlink: 1, Size: size, Version: size}
}

func (s *StalenessSuite) serves(be *cachedBackend, size uint64, why string) {
	a, st := be.Stat(context.Background(), "now")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(size, a.Size, why)
}

func (s *StalenessSuite) TestRemoteChangeUnderAnOldName() {
	p, err := persist.Open(persist.Options{Root: s.T().TempDir()})
	s.Require().NoError(err)
	be := s.newBackend(p)
	be.validity.markGlobalVerified()
	push := newSubscribeConsumer(nil, "v", &subscribeBackendAdapter{be}, be.validity, be.rec)
	mutated := func(path string) {
		push.handle(&proto.SubscribeEvent{Kind: proto.SubscribeEvent_MUTATED, Path: path, Ino: 7, Generation: 8})
	}
	answer := func(size uint64) {
		s.inner.EXPECT().Stat(mock.Anything, "now").Return(movedAttr(size), proto.FsError_FS_OK).Once()
	}
	answer(1)
	s.serves(be, 1, "fetched")
	s.serves(be, 1, "cached")
	push.handle(&proto.SubscribeEvent{Kind: proto.SubscribeEvent_MUTATED, Path: "other", Ino: 70, Generation: 8})
	s.serves(be, 1, "another file changed")

	mutated("old")
	answer(2)
	s.serves(be, 2, "in memory")
	be.attr.st.removeKey("now") // evicted: only the disk has it
	mutated("")                 // the server leaves a name out whose directory is gone
	answer(3)
	s.serves(be, 3, "on disk")

	mutated("old")
	s.inner.EXPECT().Stat(mock.Anything, "now").RunAndReturn(func(context.Context, string) (*backend.Attr, proto.FsError) {
		mutated("old")
		return movedAttr(3), proto.FsError_FS_OK
	}).Once()
	s.serves(be, 3, "sampled before the change")
	answer(4)
	s.serves(be, 4, "that answer was not kept")
}

func (s *StalenessSuite) TestOwnChangeThroughAMovedHandle() {
	be := s.newBackend(nil)
	be.validity.markGlobalVerified()
	fh := iomocks.NewMockFileHandle(s.T())
	fh.EXPECT().Unwrap().Return(fh).Maybe()
	ch := newCachedHandle(idHandle{fh, movedFile}, "old")
	ch.path.RelocateDetached("old")
	size := uint64(1)
	s.inner.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(4, proto.FsError_FS_OK)
	s.inner.EXPECT().FSetAttr(mock.Anything, mock.Anything, mock.Anything).Return(nil, proto.FsError_FS_OK)
	s.inner.EXPECT().Allocate(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(proto.FsError_FS_OK)
	s.inner.EXPECT().CopyFileRange(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(4, proto.FsError_FS_OK)
	s.inner.EXPECT().Stat(mock.Anything, "now").RunAndReturn(func(context.Context, string) (*backend.Attr, proto.FsError) {
		return movedAttr(size), proto.FsError_FS_OK
	})
	ctx := context.Background()
	s.serves(be, 1, "fetched")
	for name, change := range map[string]func(){
		"write":     func() { _, _ = be.Write(ctx, ch, 0, []byte("data")) },
		"ftruncate": func() { _, _ = be.FSetAttr(ctx, ch, backend.SetAttrIn{Valid: backend.FATTR_SIZE}) },
		"allocate":  func() { _ = be.Allocate(ctx, ch, 0, 4, 0) },
		"copy":      func() { _, _ = be.CopyFileRange(ctx, ch, 0, ch, 0, 4, 0) },
	} {
		size++
		change()
		s.serves(be, size, name)
	}
}

// idHandle is a handle that knows its file, as the transport's do.
type idHandle struct {
	backend.FileHandle
	id backend.FileID
}

func (h idHandle) FileID() backend.FileID     { return h.id }
func (h idHandle) Unwrap() backend.FileHandle { return h }

// TestBumpKeepsToItsFile: a write updates the cached size in place. That must
// neither cost the entry nor save one that a change under another name outdated.
func (s *AttrCacheTestSuite) TestBumpKeepsToItsFile() {
	s.c.attrTTL = time.Hour
	s.c.putPositive("now", movedAttr(1))
	s.True(s.c.bumpSize("now", movedFile, 10, 9, 0))
	s.True(s.c.bumpSize("now", movedFile, 20, 10, 0), "its own changes are in it")
	s.c.files.changed(movedFile)
	s.False(s.c.bumpSize("now", movedFile, 30, 10, 0))
	_, hit, _ := s.c.get("now")
	s.False(hit)

	tok := s.c.token("now")
	s.c.putReply("now", movedAttr(5), 0, tok, true)
	_, hit, _ = s.c.get("now")
	s.True(hit, "a mutation's own reply")
	tok = s.c.token("now")
	s.c.files.changed(movedFile)
	s.c.putReply("now", movedAttr(5), 0, tok, true)
	_, hit, _ = s.c.get("now")
	s.False(hit, "the reply may be older than the other change")
}
