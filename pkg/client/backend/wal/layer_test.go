package wal_test

// layer_test.go — tests for the WAL backend layer.
//
// Test setup:
//   - inner: real memfs.MemFS (in-memory reference backend)
//   - mgr:   real delegation.Manager with controlled grant set
//   - log:   real BboltLog (t.TempDir)
//   - overlay: real Overlay
//   - coord: real Coordinator wrapping log+overlay
//   - layer: NewLayer(inner, mgr, coord)
//
// Test coverage:
//   1. Delegated Create → layer.Stat returns it; memfs (inner) never saw it.
//   2. Delegated Mkdir → layer.Stat returns it; inner.Stat returns ENOENT.
//   3. Delegated Unlink → ListDir omits the entry (overlay tombstone via ListMerge).
//   4. BASE-DELTA TYPE PRESERVATION (highest-risk):
//      put a DIRECTORY in memfs; delegated SetAttr(chmod perm) → layer.Stat
//      returns a DIRECTORY with new perm bits. Assert S_IFMT is DIR, NOT file.
//   5. BASE-DELTA SIZE: write past base EOF → layer.Stat reports grown size.
//   6. Non-delegated op → passthrough to memfs; memfs sees the Mkdir.
//   7. Cross-subtree rename → synchronous (memfs sees the rename).
//   8. In-delegation rename → deferred (memfs does not see it, overlay reflects it).
//   9. Read of delegated pending path → overlay bytes merged over inner.
//  10. GetXAttr: pending set → overlay val; pending removal → ENO_XATTR; no pending → inner.

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/client/backend/delegation"
	"go.gmountie.dev/gmountie/pkg/client/backend/memfs"
	"go.gmountie.dev/gmountie/pkg/client/backend/wal"
	"go.gmountie.dev/gmountie/pkg/proto"
	"google.golang.org/grpc/metadata"
)

// ── test helpers ──────────────────────────────────────────────────────────────

// noopInv satisfies delegation.CacheInvalidator without doing anything.
type noopInv struct{}

func (noopInv) InvalidateSubtree(_ string) {}

// openLog opens a BboltLog in t.TempDir.
func openLayerLog(t *testing.T) *wal.BboltLog {
	t.Helper()
	l, err := wal.Open(filepath.Join(t.TempDir(), "layer_wal.db"))
	if err != nil {
		t.Fatalf("open wal log: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// fakeApplyStream is an external-package fake for proto.RpcFs_ApplyClient
// (a grpc.ClientStreamingClient[proto.WalOp, proto.ApplyAck]). It records
// every sent WalOp and, on CloseAndRecv, acks the highest seq it saw — i.e.
// it always fully commits whatever batch it is given. This lets tests drive
// a REAL wal.Coordinator.Flush / FlushForRecall to completion (the fixture
// guidance's alternative to the unexported commitFlushedForTest hook, which
// this external _test package cannot reach).
type fakeApplyStream struct {
	mu   sync.Mutex
	sent []*proto.WalOp
}

func (f *fakeApplyStream) Send(op *proto.WalOp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, op)
	return nil
}

func (f *fakeApplyStream) CloseAndRecv() (*proto.ApplyAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var wm uint64
	if len(f.sent) > 0 {
		wm = f.sent[len(f.sent)-1].Seq
	}
	return &proto.ApplyAck{Watermark: wm}, nil
}

func (f *fakeApplyStream) Header() (metadata.MD, error) { return nil, nil } //nolint:nilnil // fake gRPC stream: no metadata and no error is the correct test-double contract
func (f *fakeApplyStream) Trailer() metadata.MD         { return nil }
func (f *fakeApplyStream) CloseSend() error             { return nil }
func (f *fakeApplyStream) Context() context.Context     { return context.Background() }
func (f *fakeApplyStream) SendMsg(m any) error          { return nil }
func (f *fakeApplyStream) RecvMsg(m any) error          { return io.EOF }

var _ proto.RpcFs_ApplyClient = (*fakeApplyStream)(nil)

// ── LayerSuite ────────────────────────────────────────────────────────────────

type LayerSuite struct {
	suite.Suite
	fs    backend.FileSystemBackend // inner (base) backend — memfs.New()
	mgr   *delegation.Manager
	log   *wal.BboltLog
	ovl   *wal.Overlay
	coord *wal.Coordinator
	layer backend.FileSystemBackend
	ctx   context.Context

	// applyStreamsMu guards applyStreams — the set of fakeApplyStream instances
	// minted by the WithApplyFactory closure below, one per Flush/Fsync call.
	// Tests that need to inspect exactly which ops were sent to the (fake) wire
	// — e.g. asserting a rename's pre-flush never sent an OpRename — read this
	// after the call returns.
	applyStreamsMu sync.Mutex
	applyStreams   []*fakeApplyStream
}

func (s *LayerSuite) SetupTest() {
	s.fs = memfs.New()
	s.mgr = delegation.NewManager(noopInv{})
	s.log = openLayerLog(s.T())
	s.ovl = wal.NewOverlay()
	s.applyStreams = nil
	// WithApplyFactory wires a fake Apply stream that always fully commits
	// whatever it is sent, so tests can drive a REAL Flush/FlushForRecall to
	// completion (see fakeApplyStream doc comment). Harmless for tests that
	// never call Flush. Each minted stream is recorded in s.applyStreams so
	// tests can inspect exactly what was sent.
	s.coord = wal.NewCoordinator(s.mgr, s.log, s.ovl,
		wal.WithApplyFactory(func(_ context.Context) (proto.RpcFs_ApplyClient, error) {
			st := &fakeApplyStream{}
			s.applyStreamsMu.Lock()
			s.applyStreams = append(s.applyStreams, st)
			s.applyStreamsMu.Unlock()
			return st, nil
		}),
	)
	s.layer = wal.NewLayer(s.fs, s.mgr, s.coord)
	s.ctx = context.Background()
}

// sentOps flattens every WalOp sent across all fakeApplyStream instances
// minted so far (i.e. every op that has gone through a Flush/Fsync call).
func (s *LayerSuite) sentOps() []*proto.WalOp {
	s.applyStreamsMu.Lock()
	defer s.applyStreamsMu.Unlock()
	var out []*proto.WalOp
	for _, st := range s.applyStreams {
		st.mu.Lock()
		out = append(out, st.sent...)
		st.mu.Unlock()
	}
	return out
}

// grant makes root and all paths under it delegated.
func (s *LayerSuite) grant(root string) {
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: root})
}

// flushAll drives a real, full Flush of every op currently in the WAL log
// (the fakeApplyStream always fully commits). Standing in for a completed
// interval flush.
func (s *LayerSuite) flushAll() {
	ops, err := s.log.Replay(0)
	s.Require().NoError(err)
	s.Require().NotEmpty(ops, "flushAll requires at least one pending op")
	s.Require().NoError(s.coord.Flush(s.ctx, ops[len(ops)-1].Seq))
}

// writeInner materialises path with data directly in the inner memfs
// backend, standing in for the real server-side Apply pipeline (out of scope
// for this unit test — the property under test is the Layer's read/write
// routing, not the Apply pipeline itself).
func (s *LayerSuite) writeInner(path string, data []byte) {
	parent, name := splitInnerPath(path)
	_, _, ferr := s.fs.Create(s.ctx, parent, name, 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	fh, ferr := s.fs.Open(s.ctx, path, 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.fs.Write(s.ctx, fh, 0, data)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().Equal(proto.FsError_FS_OK, s.fs.Release(s.ctx, fh))
}

// splitInnerPath splits a memfs-convention path ("dir/f.txt") into parent
// ("dir") and name ("f.txt"); a root-level path ("f.txt") splits to ("", "f.txt").
func splitInnerPath(path string) (parent, name string) {
	idx := strings.LastIndex(path, "/")
	if idx < 0 {
		return "", path
	}
	return path[:idx], path[idx+1:]
}

// ── Test 1: delegated Create → overlay visible; memfs never sees it ───────────

func (s *LayerSuite) TestDelegatedCreate_VisibleViaOverlay_InnerUntouched() {
	s.grant("dir")

	// Pre-create the parent in memfs so Lookup on parent works.
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, attr, ferr := s.layer.Create(s.ctx, "dir", "file.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(fh)
	s.Require().NotNil(attr)
	s.Equal("dir/file.txt", fh.Path())

	// layer.Stat must return the overlay attr.
	got, ferr := s.layer.Stat(s.ctx, "dir/file.txt")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(got)
	s.Equal(uint32(0o100644), got.Mode, "mode must match overlay create mode")

	// Inner (memfs) must not have seen the file.
	_, innerErr := s.fs.Stat(s.ctx, "dir/file.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "memfs must not have the file")
}

// ── Test 2: delegated Mkdir → overlay visible; inner returns ENOENT ───────────

func (s *LayerSuite) TestDelegatedMkdir_VisibleViaOverlay_InnerUntouched() {
	s.grant("repo")

	attr, ferr := s.layer.Mkdir(s.ctx, "repo/src", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(attr)
	s.Equal(uint32(0o40755), attr.Mode)

	// layer.Stat serves from overlay.
	got, ferr := s.layer.Stat(s.ctx, "repo/src")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint32(0o40755), got.Mode)

	// inner has no knowledge.
	_, innerErr := s.fs.Stat(s.ctx, "repo/src")
	s.Equal(proto.FsError_FS_ENOENT, innerErr)
}

// TestStatFsOfANameTheServerDoesNotHave: the server is asked about the closest
// directory it has.
func (s *LayerSuite) TestStatFsOfANameTheServerDoesNotHave() {
	_, ferr := s.fs.Mkdir(s.ctx, "repo", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	inner := &statFsRecorder{FileSystemBackend: s.fs}
	s.layer = wal.NewLayer(inner, s.mgr, s.coord)
	s.grant("repo")
	for _, d := range []string{"repo/new", "repo/new/sub"} {
		_, ferr = s.layer.Mkdir(s.ctx, d, 0o40755)
		s.Require().Equal(proto.FsError_FS_OK, ferr)
	}
	for _, p := range []string{"repo", "repo/new", "repo/new/sub", "repo/new/sub/gone", "other", ""} {
		_, _ = s.layer.StatFs(s.ctx, p)
	}
	s.Equal([]string{"repo", "repo", "repo", "repo", "other", ""}, inner.paths)
}

type statFsRecorder struct {
	backend.FileSystemBackend
	paths []string
}

func (r *statFsRecorder) StatFs(ctx context.Context, path string) (*backend.StatFs, proto.FsError) {
	r.paths = append(r.paths, path)
	return r.FileSystemBackend.StatFs(ctx, path)
}

// ── Test 3: delegated Unlink → ListDir omits the unlinked entry ───────────────

func (s *LayerSuite) TestDelegatedUnlink_ListDirOmitsEntry() {
	// Create dir + file in memfs.
	_, err := s.fs.Mkdir(s.ctx, "proj", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "proj", "main.go", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.grant("proj")

	// Confirm it appears before unlink.
	entries, ferr := s.layer.ListDir(s.ctx, "proj")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	names := dirNames(entries)
	s.Contains(names, "main.go", "should appear before unlink")

	// Delegated Unlink.
	ferr = s.layer.Unlink(s.ctx, "proj/main.go")
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// Must not appear in listing after overlay tombstone.
	entries, ferr = s.layer.ListDir(s.ctx, "proj")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	names = dirNames(entries)
	s.NotContains(names, "main.go", "tombstoned entry must be absent from listing")

	// memfs still has the file (deferred).
	_, innerErr := s.fs.Stat(s.ctx, "proj/main.go")
	s.Equal(proto.FsError_FS_OK, innerErr, "memfs must still have the file (unlink deferred)")
}

// ── Test 4: BASE-DELTA TYPE PRESERVATION ──────────────────────────────────────
//
// Put a DIRECTORY in memfs; apply a delegated SetAttr (chmod) on it. The layer
// must return S_IFDIR with the new permission bits — NOT a plain file mode.

func (s *LayerSuite) TestBaseDelta_DirectoryTypeBitsPreserved_AfterChmod() {
	// Create a real directory in memfs with mode 0o40755.
	_, err := s.fs.Mkdir(s.ctx, "shared", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.grant("shared")

	// SetAttr: chmod only (FATTR_MODE, new perm 0o700).
	newPerm := uint32(0o700)
	in := backend.SetAttrIn{
		Valid: backend.FATTR_MODE,
		Mode:  newPerm, // permission bits only — no S_IFMT
	}
	got, ferr := s.layer.SetAttr(s.ctx, "shared", in)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(got)

	// TYPE BITS: must still be S_IFDIR.
	typeBits := got.Mode & uint32(syscall.S_IFMT)
	s.Equal(uint32(syscall.S_IFDIR), typeBits,
		"base-delta SetAttr must preserve the S_IFDIR type bits (got mode %#o)", got.Mode)

	// PERMISSION BITS: must reflect the new chmod.
	permBits := got.Mode & 0o7777
	s.Equal(newPerm, permBits,
		"base-delta SetAttr must apply the new permission bits (got mode %#o)", got.Mode)

	// Stat must return the same merged view.
	statGot, ferr := s.layer.Stat(s.ctx, "shared")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(got.Mode, statGot.Mode, "Stat must agree with SetAttr result")
}

// ── Test 5: BASE-DELTA SIZE — write past base EOF ─────────────────────────────

func (s *LayerSuite) TestBaseDelta_SizeGrowsAfterWritePastEOF() {
	// Create a 5-byte file in memfs.
	_, _, ferr := s.fs.Create(s.ctx, "", "data.bin", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	fh, ferr := s.fs.Open(s.ctx, "data.bin", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.fs.Write(s.ctx, fh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_ = s.fs.Release(s.ctx, fh)

	// Confirm base size = 5.
	baseAttr, ferr := s.fs.Stat(s.ctx, "data.bin")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint64(5), baseAttr.Size)

	s.grant("data.bin") // grant the specific file path

	// Inject a write-past-EOF op into the overlay manually via RecordOp.
	// (The coordinator's drain routes the bytes; here we simulate
	// what the drain produces in the overlay.)
	recErr := s.coord.RecordOp(wal.Op{
		Kind:   wal.OpWrite,
		Path:   "data.bin",
		Offset: 5,
		Data:   []byte("world"),
	})
	s.Require().NoError(recErr)

	// layer.Stat must report size = 10 (max of base=5, pending=[5,10)).
	got, ferr := s.layer.Stat(s.ctx, "data.bin")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint64(10), got.Size,
		"size must be max(base=5, pending-end=10)=10 after write-past-EOF")
}

// ── Test 6: non-delegated op → passthrough; memfs sees it ────────────────────

func (s *LayerSuite) TestNonDelegated_PassthroughToInner() {
	// No grants → path is not delegated.
	attr, ferr := s.layer.Mkdir(s.ctx, "work", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(attr)

	// memfs must have the directory.
	got, ferr := s.fs.Stat(s.ctx, "work")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint32(syscall.S_IFDIR)|uint32(0o755), got.Mode)
}

// ── Test 7: cross-subtree rename → synchronous (memfs sees it) ───────────────

func (s *LayerSuite) TestCrossSubtreeRename_Synchronous() {
	// Create two top-level entries in memfs.
	_, err := s.fs.Mkdir(s.ctx, "a", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "a", "f.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, err = s.fs.Mkdir(s.ctx, "b", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	// Grant only "a"; "b" is NOT delegated.
	s.grant("a")

	// Rename a/f.txt → b/f.txt crosses the delegated/non-delegated boundary.
	ferr := s.layer.Rename(s.ctx, "a/f.txt", "b/f.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// memfs must have received the rename synchronously.
	_, innerErr := s.fs.Stat(s.ctx, "b/f.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "memfs must see the cross-subtree rename")
	_, innerErr = s.fs.Stat(s.ctx, "a/f.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "old path must be gone in memfs")
}

// ── Test 8: base-only rename (source pre-exists in inner) goes synchronous ───
//
// TestRenameOfBaseOnlyPathGoesSynchronous replaces the old
// TestInDelegationRename_Deferred, which pinned the BUG this task fixes: a
// deferred rename of a base-only (not overlay-created) file tombstoned the
// source in the overlay but synthesised nothing at the destination, so
// `mv delegated/old.txt delegated/new.txt && cat delegated/new.txt` returned
// ENOENT until the next flush. Under the new contract (RecordOp's atomic
// ownership check gates deferral) a base-only source is not overlay-owned
// (ErrNotOwned), so the rename executes
// synchronously against inner immediately — no ENOENT window, nothing
// deferred in the WAL.
func (s *LayerSuite) TestRenameOfBaseOnlyPathGoesSynchronous() {
	// Create source file in memfs (base-only — never touched via the layer).
	_, err := s.fs.Mkdir(s.ctx, "delegated", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "delegated", "old.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.grant("delegated")

	ferr := s.layer.Rename(s.ctx, "delegated/old.txt", "delegated/new.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// memfs must have received the rename synchronously — no deferred window.
	_, innerErr := s.fs.Stat(s.ctx, "delegated/new.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "base-only rename must reach inner synchronously")
	_, innerErr = s.fs.Stat(s.ctx, "delegated/old.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "old path must be gone in memfs")

	// Nothing deferred in the WAL.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "no deferred rename recorded for a base-only source")
}

// ── Test 8b: overlay-owned rename (atomic-write fast path) stays deferred ────
//
// TestRenameOfOverlayCreatedFileStaysDeferred pins the surviving fast path:
// when the rename's source is entirely the overlay's own creation (the
// `create tmp → rename over` atomic-write idiom), the overlay CAN represent
// the destination, so the rename still defers via the WAL — inner is never
// touched and the destination is visible immediately (RYOW).
func (s *LayerSuite) TestRenameOfOverlayCreatedFileStaysDeferred() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	_, _, st := s.layer.Create(s.ctx, "dir", "tmp.txt", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)

	st = s.layer.Rename(s.ctx, "dir/tmp.txt", "dir/final.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)

	// inner must NOT have seen either path — the rename is purely in the overlay.
	_, innerErr := s.fs.Stat(s.ctx, "dir/final.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "overlay-owned rename must not reach inner")

	// The WAL log must contain the deferred OpRename.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	found := false
	for _, op := range ops {
		if op.Kind == wal.OpRename {
			found = true
		}
	}
	s.True(found, "deferred OpRename must be recorded in the WAL")

	// RYOW: destination visible immediately; source gone.
	attr, ferr := s.layer.Stat(s.ctx, "dir/final.txt")
	s.Equal(proto.FsError_FS_OK, ferr)
	s.NotNil(attr, "RYOW: destination visible immediately")

	_, ferr = s.layer.Stat(s.ctx, "dir/tmp.txt")
	s.Equal(proto.FsError_FS_ENOENT, ferr, "RYOW: source tombstoned")
}

// ── Test 8c: rename of a pending base-delta source flushes then syncs ────────
//
// TestRenameFlushesPendingBaseDeltaBeforeSyncRename is the discriminating case
// for the flush-first rule: the source is NOT overlay-owned (it is a
// base-delta node — a pre-existing inner file with a pending SetAttr), so the
// rename must run synchronously against inner. But if it ran synchronously
// WITHOUT first flushing, the pending SetAttr recorded against the old path
// would be stranded — the next flush would try to apply it to a path the
// rename already moved away from, and the server would ENOENT it (ordered
// halt = data loss). Rename must therefore flush the pending SetAttr first
// (observed here as it landing on the fake Apply stream, with the WAL log
// left empty), and only then execute the rename against inner. Crucially, the
// fake Apply stream must never see an OpRename — the rename itself always
// took the synchronous inner path, never the WAL.
func (s *LayerSuite) TestRenameFlushesPendingBaseDeltaBeforeSyncRename() {
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	s.writeInner("dir/data.txt", []byte("AAAA"))
	s.grant("dir")

	// SetAttr (mtime touch) on a base-only path creates a base-delta overlay
	// node with pending state — RecordOp must refuse an OpRename for it
	// (ErrNotOwned: a base-delta node is not overlay-owned).
	mtime := time.Unix(1_700_000_000, 0)
	_, ferr := s.layer.SetAttr(s.ctx, "dir/data.txt", backend.SetAttrIn{
		Valid: backend.FATTR_MTIME,
		Mtime: &mtime,
	})
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.True(s.coord.Has("dir/data.txt"), "SetAttr must have created a pending base-delta node")

	ferr = s.layer.Rename(s.ctx, "dir/data.txt", "dir/moved.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// The pending SetAttr must have been flushed (WAL log now empty) before the
	// synchronous rename ran.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "pending base-delta state must be flushed before the sync rename, leaving the WAL empty")

	// The synchronous rename must have reached inner.
	_, innerErr := s.fs.Stat(s.ctx, "dir/moved.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "base-delta rename must reach inner synchronously")
	_, innerErr = s.fs.Stat(s.ctx, "dir/data.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "old path must be gone in memfs")

	// The flush must have carried the pending SetAttr — and the rename itself
	// must NEVER have gone through the WAL (no OpRename ever sent to Apply).
	var sawSetAttr, sawRename bool
	for _, op := range s.sentOps() {
		if op.GetSetAttr() != nil {
			sawSetAttr = true
		}
		if op.GetRename() != nil {
			sawRename = true
		}
	}
	s.True(sawSetAttr, "the flush must have sent the pending SetAttr")
	s.False(sawRename, "the rename must never be deferred through the WAL for a base-delta source")
}

// TestDirCreatedOverDeletedFileHidesServerFile: unlink a server file and mkdir
// the same name (both deferred). The server still has the FILE: lookups under
// the new directory and its listing must not consult it (found by the torture
// harness as ENOTDIR on the next mkdir inside).
func (s *LayerSuite) TestDirCreatedOverDeletedFileHidesServerFile() {
	_, ferr := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.writeInner("dir/x", []byte("old file"))
	s.grant("dir")

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "dir/x"))
	_, ferr = s.layer.Mkdir(s.ctx, "dir/x", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	attr, ferr := s.layer.Lookup(s.ctx, "dir", "x")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint32(syscall.S_IFDIR), attr.Mode&syscall.S_IFMT)

	_, ferr = s.layer.Lookup(s.ctx, "dir/x", "child")
	s.Equal(proto.FsError_FS_ENOENT, ferr, "a child of an overlay-created dir is not looked up on the server")
	_, ferr = s.layer.Stat(s.ctx, "dir/x/child")
	s.Equal(proto.FsError_FS_ENOENT, ferr)

	entries, ferr := s.layer.ListDir(s.ctx, "dir/x")
	s.Require().Equal(proto.FsError_FS_OK, ferr, "the listing of an overlay-created dir never reads the server's file")
	s.Empty(entries)

	_, ferr = s.layer.Mkdir(s.ctx, "dir/x/child", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	entries, ferr = s.layer.ListDir(s.ctx, "dir/x")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Len(entries, 1)
}

// TestSyncRenameFlushesPendingDestinationAncestor: renaming a server file into
// a directory that so far exists only in the overlay must flush first — the
// server cannot rename into a directory it has not seen.
func (s *LayerSuite) TestSyncRenameFlushesPendingDestinationAncestor() {
	_, ferr := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.writeInner("dir/src", []byte("data"))
	// The fake Apply stream commits without materialising; pre-create the
	// directory in the base so the synchronous rename can succeed after the
	// flush the property is about.
	_, ferr = s.fs.Mkdir(s.ctx, "dir/new", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.grant("dir")
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rmdir(s.ctx, "dir/new"))
	_, ferr = s.layer.Mkdir(s.ctx, "dir/new", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rename(s.ctx, "dir/src", "dir/new/src", 0))

	ops, err := s.log.Replay(0)
	s.Require().NoError(err)
	s.Empty(ops, "the pending ancestor must be flushed before the synchronous rename")
	var sawMkdir bool
	for _, op := range s.sentOps() {
		if op.GetMkdir() != nil {
			sawMkdir = true
		}
	}
	s.True(sawMkdir, "the flush must carry the destination's pending mkdir")
}

// TestXattrProbeOnOverlayCreatedFileIsLocal: the kernel probes
// security.capability before every write; for a file that exists only in the
// overlay the answer (no such xattr) is known locally — no inner call.
func (s *LayerSuite) TestXattrProbeOnOverlayCreatedFileIsLocal() {
	_, ferr := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.grant("dir")
	_, _, ferr = s.layer.Create(s.ctx, "dir", "new", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.layer.GetXAttr(s.ctx, "dir/new", "security.capability")
	s.Equal(proto.FsError_FS_ENO_XATTR, ferr, "absent, answered from the overlay (memfs never saw the file)")
}

// ── Test 8d: rename ownership is decided atomically with the append ──────────
//
// TestRecordOpRenameRefusedAfterFlushClearsOwnership pins the RecordOp-side
// contract for the ownership race: a full-create node is seeded, then a real
// flush commits it and clears the overlay — exactly the state a commitFlushed
// racing an unlocked ownership pre-check would produce. RecordOp(OpRename)
// must then refuse with ErrNotOwned instead of appending a rename that would
// tombstone the source and synthesize nothing (both paths ENOENT locally).
func (s *LayerSuite) TestRecordOpRenameRefusedAfterFlushClearsOwnership() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	_, _, st := s.layer.Create(s.ctx, "dir", "tmp.txt", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.True(s.coord.Has("dir/tmp.txt"), "the create must be pending in the overlay")

	// A real flush commits the create and clears the overlay node.
	s.flushAll()
	s.False(s.coord.Has("dir/tmp.txt"), "flush must clear the overlay node")

	recErr := s.coord.RecordOp(wal.Op{Kind: wal.OpRename, Path: "dir/tmp.txt", NewPath: "dir/final.txt"})
	s.Require().ErrorIs(recErr, wal.ErrNotOwned,
		"rename of a source the overlay no longer owns must be refused atomically")

	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "no OpRename may be appended for a non-owned source")
}

// TestRenameOfJustFlushedSyntheticFileGoesSynchronous is the Layer-level view
// of the same race outcome: renaming a synthetic file whose overlay node was
// just cleared by a flush must take the synchronous path — the inner rename
// executes, and no OpRename ever enters the log or crosses the Apply stream.
func (s *LayerSuite) TestRenameOfJustFlushedSyntheticFileGoesSynchronous() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, st := s.layer.Create(s.ctx, "dir", "tmp.txt", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, st = s.layer.Write(s.ctx, fh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))

	// Simulate the completed flush: prime inner with the materialised file
	// (standing in for the server-side Apply pipeline) and drive a real Flush
	// so the overlay actually clears.
	s.writeInner("dir/tmp.txt", []byte("hello"))
	s.flushAll()
	s.False(s.coord.Has("dir/tmp.txt"), "overlay must be cleared after the flush")

	st = s.layer.Rename(s.ctx, "dir/tmp.txt", "dir/final.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, st)

	// The rename executed synchronously against inner.
	_, innerErr := s.fs.Stat(s.ctx, "dir/final.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "just-flushed rename must reach inner synchronously")
	_, innerErr = s.fs.Stat(s.ctx, "dir/tmp.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "old path must be gone in inner")

	// ...and never through the WAL: no OpRename in the log or on the wire.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	for _, op := range ops {
		s.NotEqual(wal.OpRename, op.Kind, "no OpRename may be deferred for a non-owned source")
	}
	for _, w := range s.sentOps() {
		s.Nil(w.GetRename(), "no OpRename may cross the Apply stream")
	}
}

// ── Test 9: Read on delegated pending path → overlay bytes merged ─────────────

func (s *LayerSuite) TestDelegatedRead_OverlayBytesMerged() {
	// Create a file in memfs with initial bytes "hello".
	_, _, ferr := s.fs.Create(s.ctx, "", "msg.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	wfh, ferr := s.fs.Open(s.ctx, "msg.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.fs.Write(s.ctx, wfh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_ = s.fs.Release(s.ctx, wfh)

	s.grant("msg.txt") // grant the specific file path

	// Inject a pending overlay write for the last byte (override 'o' with 'O').
	recErr := s.coord.RecordOp(wal.Op{
		Kind:   wal.OpWrite,
		Path:   "msg.txt",
		Offset: 4,
		Data:   []byte("O"),
	})
	s.Require().NoError(recErr)

	// Open a handle (from inner, since the file really exists there).
	fh, ferr := s.layer.Open(s.ctx, "msg.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	defer func() { _ = s.layer.Release(s.ctx, fh) }()

	dest := make([]byte, 5)
	n, ferr := s.layer.Read(s.ctx, fh, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(5, n)
	s.Equal([]byte("hellO"), dest, "pending overlay byte must override base byte")
}

// ── Test 10: GetXAttr — pending set/removal/passthrough ──────────────────────

func (s *LayerSuite) TestGetXAttr_OverlayState() {
	// Create a base file in memfs.
	_, _, err := s.fs.Create(s.ctx, "", "xtest.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)
	// Set a base xattr in memfs.
	ferr := s.fs.SetXAttr(s.ctx, "xtest.txt", "user.color", []byte("red"), 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	s.grant("")

	// 1. No pending state → falls through to inner → "red".
	val, ferr := s.layer.GetXAttr(s.ctx, "xtest.txt", "user.color")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal([]byte("red"), val, "no pending state: must fall through to inner")

	// 2. Delegated SetXAttr → pending set → layer returns new value.
	ferr = s.layer.SetXAttr(s.ctx, "xtest.txt", "user.color", []byte("blue"), 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	val, ferr = s.layer.GetXAttr(s.ctx, "xtest.txt", "user.color")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal([]byte("blue"), val, "pending set must override inner xattr")

	// 3. Delegated RemoveXAttr → pending removal → ENO_XATTR.
	ferr = s.layer.RemoveXAttr(s.ctx, "xtest.txt", "user.color")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.layer.GetXAttr(s.ctx, "xtest.txt", "user.color")
	s.Equal(proto.FsError_FS_ENO_XATTR, ferr, "pending removal must return ENO_XATTR without hitting inner")
}

// ── Test 11: HEADLINE — Create → Write → Read, no flush, memfs untouched ─────
//
// THE HEADLINE TEST: a delegated Create returns a syntheticHandle
// that is immediately writable and readable through the overlay, before any
// WAL flush. inner (memfs) must never see the file.

func (s *LayerSuite) TestSyntheticHandle_CreateWriteRead_PreFlush() {
	s.grant("d")

	// Pre-create parent in memfs so delegation oracle knows the subtree.
	_, err := s.fs.Mkdir(s.ctx, "d", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	// Create a new file under the delegation — returns a syntheticHandle.
	fh, _, ferr := s.layer.Create(s.ctx, "d", "f.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(fh)

	// Write "hello" via the syntheticHandle.
	n, ferr := s.layer.Write(s.ctx, fh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint32(5), n)

	// Read back "hello" via the same handle (overlay only, no inner).
	dest := make([]byte, 5)
	rn, ferr := s.layer.Read(s.ctx, fh, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(5, rn)
	s.Equal([]byte("hello"), dest, "Read must return the bytes written via syntheticHandle")

	// Stat: size must reflect the write.
	attr, ferr := s.layer.Stat(s.ctx, "d/f.txt")
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint64(5), attr.Size, "Stat must report the written size")

	// Release the handle.
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))

	// memfs (inner) must NOT have seen the file at all.
	_, innerErr := s.fs.Stat(s.ctx, "d/f.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "memfs must not have the file before WAL flush")
}

// ── Test 12: Close + reopen → still readable via new syntheticHandle ──────────
//
// After Release + Open on the same overlay-created path, Open must return a
// fresh syntheticHandle (not call inner), and Read must still return the
// previously written bytes.

func (s *LayerSuite) TestSyntheticHandle_Reopen_StillReadable() {
	s.grant("d")
	_, err := s.fs.Mkdir(s.ctx, "d", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, ferr := s.layer.Create(s.ctx, "d", "g.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	_, ferr = s.layer.Write(s.ctx, fh, 0, []byte("world"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))

	// Reopen — must return a syntheticHandle (not ENOENT from inner).
	fh2, ferr := s.layer.Open(s.ctx, "d/g.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(fh2)
	defer func() { _ = s.layer.Release(s.ctx, fh2) }()

	// Read must serve the previously written bytes.
	dest := make([]byte, 5)
	rn, ferr := s.layer.Read(s.ctx, fh2, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(5, rn)
	s.Equal([]byte("world"), dest, "re-opened syntheticHandle must serve previously written bytes")
}

// ── Test 13: Write recorded exactly once (no double-record) ──────────────────
//
// Write to a syntheticHandle must produce exactly one WAL entry (one RecordOp).
// Non-delegated Create → inner passthrough; Write on that inner handle should
// not produce any WAL entry.

func (s *LayerSuite) TestSyntheticHandle_WriteRecordedExactlyOnce() {
	s.grant("wal")
	_, err := s.fs.Mkdir(s.ctx, "wal", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, ferr := s.layer.Create(s.ctx, "wal", "only.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	_, ferr = s.layer.Write(s.ctx, fh, 0, []byte("once"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))

	// The WAL log must contain exactly 2 entries: OpCreate + OpWrite.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Require().Len(ops, 2, "WAL must have exactly OpCreate + OpWrite, no duplicates")
	s.Equal(wal.OpCreate, ops[0].Kind)
	s.Equal(wal.OpWrite, ops[1].Kind)
	s.Equal([]byte("once"), ops[1].Data)
}

// ── Test 14: non-delegated Create → passthrough; inner sees it; no WAL ────────

func (s *LayerSuite) TestNonDelegated_Create_PassthroughToInner() {
	// No grant → not delegated.
	fh, _, ferr := s.layer.Create(s.ctx, "", "direct.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(fh)
	defer func() { _ = s.layer.Release(s.ctx, fh) }()

	// memfs must have the file.
	_, innerErr := s.fs.Stat(s.ctx, "direct.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "non-delegated Create must reach inner")

	// WAL log must be empty.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "non-delegated Create must not produce a WAL entry")
}

// ── Test 15: undelegated mutation falls back to inner (contract pin) ─────────
//
// This pins the post-refactor contract: admission now lives in
// Coordinator.RecordOp, not an IsDelegated gate in the Layer. With no
// grant applied, every mutating op must still reach inner synchronously, and
// nothing may be recorded in the WAL.

func (s *LayerSuite) TestMutationFallsBackToInnerWhenNotDelegated() {
	// No grant applied.
	_, err := s.fs.Mkdir(s.ctx, "plain", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "plain", "file.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)

	st := s.layer.Unlink(s.ctx, "plain/file.txt")
	s.Equal(proto.FsError_FS_OK, st)

	_, innerErr := s.fs.Stat(s.ctx, "plain/file.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "undelegated unlink must reach inner")

	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "nothing recorded in the WAL")
}

// ── Test 16: draining region blocks, then falls back after handoff ───────────
//
// blockingRecallFlusher implements delegation.RecallFlusher and blocks
// FlushForRecall until release is closed — used to hold a root in the
// "draining" state for the duration of the test, mirroring the pattern in
// wal_test.go's TestDrain_FallsBackToWireWhileRootIsDraining. A non-nil err
// makes the flush FAIL after release: the drain ends but the grant is
// retained (aborted handoff).
type blockingRecallFlusher struct {
	release chan struct{}
	err     error
}

func (b *blockingRecallFlusher) FlushForRecall(_ context.Context, _ string) error {
	<-b.release
	return b.err
}

// TestMutationBlocksOnDrainThenFallsBackAfterHandoff is the discriminating
// test for recordDeferred: while a recall is draining the covering root,
// RecordOp refuses immediately (ErrNotDelegated), so a concurrent Unlink must
// block in mgr.WaitDrained rather than either succeeding early or forwarding
// to inner prematurely. Once the recall flush completes, the handoff drops
// the grant, the retried RecordOp is refused again, and Unlink falls back to
// inner synchronously — recording nothing in the WAL.
func (s *LayerSuite) TestMutationBlocksOnDrainThenFallsBackAfterHandoff() {
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "dir", "f.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.grant("dir")

	release := make(chan struct{})
	s.mgr.SetRecallFlusher(&blockingRecallFlusher{release: release})

	recallDone := make(chan struct{})
	go func() {
		_ = s.mgr.OnRecall(s.ctx, "dir")
		close(recallDone)
	}()

	// Wait for the recall to mark "dir" draining.
	for s.mgr.IsWriteDelegated("dir/f.txt") {
		time.Sleep(time.Millisecond)
	}
	s.True(s.mgr.IsDelegated("dir/f.txt"), "grant is still held while draining")

	unlinkDone := make(chan proto.FsError, 1)
	go func() {
		unlinkDone <- s.layer.Unlink(s.ctx, "dir/f.txt")
	}()

	// Must block while the recall flush is in flight.
	select {
	case <-unlinkDone:
		s.Fail("Unlink must block while the region is draining")
	case <-time.After(50 * time.Millisecond):
	}

	// Complete the recall flush — the handoff drops the grant.
	close(release)
	<-recallDone

	var st proto.FsError
	select {
	case st = <-unlinkDone:
	case <-time.After(2 * time.Second):
		s.FailNow("Unlink did not unblock after the drain completed")
	}
	s.Equal(proto.FsError_FS_OK, st)

	// Fell back to inner: memfs must have the unlink.
	_, innerErr := s.fs.Stat(s.ctx, "dir/f.txt")
	s.Equal(proto.FsError_FS_ENOENT, innerErr, "unlink must have reached inner after fallback")

	// Nothing recorded in the WAL (the grant was already dropped by the time
	// the retried RecordOp ran).
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "nothing must be recorded in the WAL after fallback")
}

// TestMutationBlocksOnDrainThenRedefersAfterFailedRecall is the recordDeferred
// twin of the Drain-seam N1 test: an Unlink parked mid-drain wakes after the
// recall flush FAILS — the drain is over but the grant is RETAINED (aborted
// handoff, pending ops kept). The single-snapshot rule resolves the refusal to
// RE-DEFER: the op must land in the WAL, never run synchronously against inner
// (a sync unlink would race the retained deferred state for the subtree).
func (s *LayerSuite) TestMutationBlocksOnDrainThenRedefersAfterFailedRecall() {
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = s.fs.Create(s.ctx, "dir", "f.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.grant("dir")

	release := make(chan struct{})
	s.mgr.SetRecallFlusher(&blockingRecallFlusher{release: release, err: errors.New("recall flush failed")})

	recallDone := make(chan struct{})
	go func() {
		_ = s.mgr.OnRecall(s.ctx, "dir")
		close(recallDone)
	}()

	// Wait for the recall to mark "dir" draining.
	for s.mgr.IsWriteDelegated("dir/f.txt") {
		time.Sleep(time.Millisecond)
	}

	unlinkDone := make(chan proto.FsError, 1)
	go func() {
		unlinkDone <- s.layer.Unlink(s.ctx, "dir/f.txt")
	}()

	// Must park while the recall flush is in flight.
	select {
	case <-unlinkDone:
		s.Fail("Unlink must park while the region is draining")
	case <-time.After(50 * time.Millisecond):
	}

	// The recall flush FAILS: drain ends, grant retained, handoff aborted.
	close(release)
	<-recallDone

	var st proto.FsError
	select {
	case st = <-unlinkDone:
	case <-time.After(2 * time.Second):
		s.FailNow("Unlink did not unblock after the failed recall ended the drain")
	}
	s.Equal(proto.FsError_FS_OK, st)

	// Deferred, not synchronous: the WAL holds the unlink, inner still has
	// the file (it is removed only when the WAL flushes).
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Require().Len(ops, 1, "the retried op must be recorded in the WAL")
	s.Equal(wal.OpUnlink, ops[0].Kind)
	s.Equal("dir/f.txt", ops[0].Path)

	_, innerErr := s.fs.Stat(s.ctx, "dir/f.txt")
	s.Equal(proto.FsError_FS_OK, innerErr, "inner must be untouched — the unlink was deferred, not synchronous")
}

// ── Test 17: flushed synthetic handle reads through to inner ─────────────────
//
// TestSyntheticHandleReadsAfterFlushServeFromInner is the headline regression
// test: a still-open syntheticHandle whose overlay node was cleared
// by a completed flush must serve reads from inner (the server), not empty
// data from a nil-base overlay merge.

func (s *LayerSuite) TestSyntheticHandleReadsAfterFlushServeFromInner() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, st := s.layer.Create(s.ctx, "dir", "f.txt", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, st = s.layer.Write(s.ctx, fh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	// Simulate a completed interval flush: server has the bytes, overlay is
	// clear. The real Apply pipeline is out of scope for this unit test — we
	// prime inner directly with the bytes the (fake) flush would have sent,
	// then drive the coordinator's REAL Flush so the overlay actually clears.
	s.writeInner("dir/f.txt", []byte("hello"))
	s.flushAll()
	s.False(s.coord.Has("dir/f.txt"), "overlay must be cleared after the flush")

	dest := make([]byte, 5)
	n, st := s.layer.Read(s.ctx, fh, 0, dest)
	s.Equal(proto.FsError_FS_OK, st)
	s.Equal("hello", string(dest[:n]), "read through a flushed synthetic handle must serve server bytes, not empty")
}

// ── Test 18: orphaned synthetic handle writes through after recall ───────────
//
// TestOrphanedSyntheticHandleWritesThroughAfterRecall proves the write side
// of the same bug: a still-open syntheticHandle whose delegation was recalled
// (grant dropped by a completed handoff) has nowhere left to defer its write
// to; it must write through a transient inner handle instead of failing.

func (s *LayerSuite) TestOrphanedSyntheticHandleWritesThroughAfterRecall() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, st := s.layer.Create(s.ctx, "dir", "f.txt", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, st = s.layer.Write(s.ctx, fh, 0, []byte("hello"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	// Simulate the recall flush materialising the file on the server: prime
	// inner directly (the real Apply pipeline is out of scope here).
	s.writeInner("dir/f.txt", []byte("hello"))

	// Wire the coordinator as the recall flusher and drive a REAL recall —
	// FlushForRecall flushes the WAL (the fake Apply stream acks it in full)
	// and the handoff drops the grant.
	s.mgr.SetRecallFlusher(s.coord)
	s.Require().NoError(s.mgr.OnRecall(s.ctx, "dir"))
	s.False(s.mgr.IsDelegated("dir/f.txt"), "grant must be dropped after a completed recall handoff")

	// fh is still open (never Released) — an orphaned synthetic handle. Write
	// through it must land on inner via writeThrough.
	n, st := s.layer.Write(s.ctx, fh, 5, []byte(" world"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint32(6), n)

	rfh, ferr := s.fs.Open(s.ctx, "dir/f.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	defer func() { _ = s.fs.Release(s.ctx, rfh) }()
	dest := make([]byte, 11)
	rn, ferr := s.fs.Read(s.ctx, rfh, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal("hello world", string(dest[:rn]), "orphaned synthetic handle's write must land on inner via writeThrough")
}

// ── Test 19: synthetic handle read merges pending over flushed base ──────────
//
// TestSyntheticHandleReadMergesPendingOverFlushedBase pins the baseDelta arm
// of the Read routing condition. A synthetic file is flushed (overlay cleared),
// then re-written through the same open handle while still delegated, creating
// a base-delta overlay node (pending intervals only). Reading it must merge
// pending bytes over the flushed base via readThrough, not serve a nil-base
// overlay view with holes.

func (s *LayerSuite) TestSyntheticHandleReadMergesPendingOverFlushedBase() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	// 1. Create and write "AAAA" via synthetic handle.
	fh, _, ferr := s.layer.Create(s.ctx, "dir", "f.txt", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	_, ferr = s.layer.Write(s.ctx, fh, 0, []byte("AAAA"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// 2. Flush the overlay: prime inner with flushed bytes and drive a real flush
	// (fakeApplyStream commits the batch). Overlay node is now cleared.
	s.writeInner("dir/f.txt", []byte("AAAA"))
	s.flushAll()
	s.False(s.coord.Has("dir/f.txt"), "overlay must be cleared after flush")

	// 3. Write "BB" at offset 1 through the SAME still-open handle.
	// Since the overlay node was cleared by flush, RecordOp sees ok=false and
	// creates a base-delta node with pending interval [1,3).
	n, ferr := s.layer.Write(s.ctx, fh, 1, []byte("BB"))
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(uint32(2), n)
	s.True(s.coord.Has("dir/f.txt"), "overlay must have a base-delta node after write")

	// 4. Read 4 bytes at offset 0 through the same handle. Must merge:
	//    - bytes 0, 3 from inner (flushed base "AAAA")
	//    - bytes 1-2 from overlay (pending "BB")
	//    Result: "ABBA"
	dest := make([]byte, 4)
	rn, ferr := s.layer.Read(s.ctx, fh, 0, dest)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Equal(4, rn)
	s.Equal([]byte("ABBA"), dest[:rn],
		"read through base-delta synthetic handle must merge pending over flushed base")

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))
}

// ── Test: Fsync on transport-backed handle flushes pending WAL ─────────────────

func (s *LayerSuite) TestFsyncOnTransportHandleFlushesPendingWal() {
	s.grant("dir")

	// Create the parent in memfs.
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	// Write a base file to memfs (pre-existing, not created by overlay).
	s.writeInner("dir/f.txt", []byte("base"))

	// SetAttr on the base file creates a base-delta pending state.
	newPerm := uint32(0o600)
	in := backend.SetAttrIn{
		Valid: backend.FATTR_MODE,
		Mode:  newPerm,
	}
	_, ferr := s.layer.SetAttr(s.ctx, "dir/f.txt", in)
	s.Require().Equal(proto.FsError_FS_OK, ferr)

	// Confirm pending state exists in the overlay.
	s.True(s.coord.Has("dir/f.txt"), "SetAttr must create base-delta pending state")

	// Open the file (returns inner-backed handle for base-delta path).
	fh, ferr := s.layer.Open(s.ctx, "dir/f.txt", 0)
	s.Require().Equal(proto.FsError_FS_OK, ferr)
	s.Require().NotNil(fh)

	// Fsync on the inner-backed handle must flush pending WAL state.
	ferr = s.layer.Fsync(s.ctx, fh, 0)
	s.Equal(proto.FsError_FS_OK, ferr)

	// Release the handle.
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Release(s.ctx, fh))

	// Verify the log is empty: pending SetAttr was flushed to the server.
	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	s.Empty(ops, "fsync must flush pending WAL ops for the path, leaving log empty")

	// Verify the pending SetAttr crossed the Apply stream — not just removed from log.
	var sawSetAttr bool
	for _, op := range s.sentOps() {
		if op.GetSetAttr() != nil {
			sawSetAttr = true
			break
		}
	}
	s.True(sawSetAttr, "fsync must flush the pending SetAttr over the Apply stream")
}

// ── helpers ───────────────────────────────────────────────────────────────────

func dirNames(entries []backend.DirEntryPlus) []string {
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name
	}
	return names
}

func TestLayerSuite(t *testing.T) {
	suite.Run(t, new(LayerSuite))
}

// TestWriteAfterRenameOfOpenFileRecordsNewPath: an overlay-created file is
// renamed while open (log rotation) and then written through the old fd. The
// write must be recorded against the file's NEW path — recorded against the
// moved-away path it stranded (ENOENT on flush = ordered-halt loss).
func (s *LayerSuite) TestWriteAfterRenameOfOpenFileRecordsNewPath() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	fh, _, st := s.layer.Create(s.ctx, "dir", "app.log", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rename(s.ctx, "dir/app.log", "dir/app.log.1", 0))
	s.Equal("dir/app.log.1", fh.Path())

	_, st = s.layer.Write(s.ctx, fh, 0, []byte("line\n"))
	s.Require().Equal(proto.FsError_FS_OK, st)

	ops, logerr := s.log.Replay(0)
	s.Require().NoError(logerr)
	last := ops[len(ops)-1]
	s.Equal(wal.OpWrite, last.Kind)
	s.Equal("dir/app.log.1", last.Path)

	buf := make([]byte, 16)
	n, rst := s.layer.Read(s.ctx, fh, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, rst)
	s.Equal("line\n", string(buf[:n]))
}

// TestWriteToReplacedOpenFileIsStale: a file replaced by a rename while open
// must not record its writes by path — they would land in the file that
// replaced it.
func (s *LayerSuite) TestWriteToReplacedOpenFileKeepsPrivateCopy() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)

	victim, _, st := s.layer.Create(s.ctx, "dir", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, err = s.layer.Write(s.ctx, victim, 0, []byte("old"))
	s.Require().Equal(proto.FsError_FS_OK, err)
	tmp, _, st := s.layer.Create(s.ctx, "dir", "tmp", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	_, err = s.layer.Write(s.ctx, tmp, 0, []byte("new"))
	s.Require().Equal(proto.FsError_FS_OK, err)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rename(s.ctx, "dir/tmp", "dir/f", 0))

	// The replaced file stays usable through its fd (#274): its writes go to
	// its private copy, never to the file that now owns the name.
	_, st = s.layer.Write(s.ctx, victim, 3, []byte("+"))
	s.Require().Equal(proto.FsError_FS_OK, st)
	buf := make([]byte, 8)
	n, st := s.layer.Read(s.ctx, victim, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("old+", string(buf[:n]))
	n, st = s.layer.Read(s.ctx, tmp, 0, buf)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("new", string(buf[:n]), "the file now named dir/f is untouched")
}

// TestUnlinkMkdirRmdirKeepsBaseFileHidden: a server file is unlinked, a
// directory of the same name is created and removed again — all deferred.
// The file is still on the server until the flush, so the overlay must keep
// hiding it: in Stat AND in the parent's listing.
func (s *LayerSuite) TestUnlinkMkdirRmdirKeepsBaseFileHidden() {
	s.grant(".")
	s.writeInner("e", []byte("base"))

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "e"))
	_, st := s.layer.Mkdir(s.ctx, "e", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rmdir(s.ctx, "e"))

	_, st = s.layer.Stat(s.ctx, "e")
	s.Equal(proto.FsError_FS_ENOENT, st)
	ents, st := s.layer.ListDir(s.ctx, "")
	s.Require().Equal(proto.FsError_FS_OK, st)
	for _, e := range ents {
		s.NotEqual("e", e.Name, "the unlinked base file must stay hidden in the listing")
	}
}

// TestListDirOfUndelegatedParentShowsPendingChildState: a grant rooted at a
// CHILD ("e") of an undelegated directory (the volume root) holds a pending
// unlink of that child. The parent's listing comes from the server, which
// still has the file — it must still hide it, as Lookup does.
func (s *LayerSuite) TestListDirOfUndelegatedParentShowsPendingChildState() {
	s.writeInner("e", []byte("base"))
	s.grant("e")
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "e"))

	_, st := s.layer.Stat(s.ctx, "e")
	s.Equal(proto.FsError_FS_ENOENT, st)
	ents, st := s.layer.ListDir(s.ctx, "")
	s.Require().Equal(proto.FsError_FS_OK, st)
	for _, e := range ents {
		s.NotEqual("e", e.Name, "the pending unlink must hide e in the root listing too")
	}
}

// TestReadlinkOfDeferredSymlink: a symlink created under write caching exists
// only in the overlay; readlink must answer from it (it went to the server and
// failed — `git add` of a checked-out symlink: "readlink: Stale file handle").
func (s *LayerSuite) TestReadlinkOfDeferredSymlink() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, st := s.layer.Symlink(s.ctx, "../target", "dir/link")
	s.Require().Equal(proto.FsError_FS_OK, st)

	got, st := s.layer.Readlink(s.ctx, "dir/link")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("../target", got)

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "dir/link"))
	_, st = s.layer.Readlink(s.ctx, "dir/link")
	s.Equal(proto.FsError_FS_ENOENT, st)
}

// TestPrivilegedXattrIsNotDeferred: the server refuses such names, so the write
// cache must not acknowledge them and fail the whole batch later.
func (s *LayerSuite) TestPrivilegedXattrIsNotDeferred() {
	s.writeInner("f", []byte("x"))
	s.grant("")
	before := s.coord.Stats().PendingOps
	s.layer.SetXAttr(s.ctx, "f", "security.capability", []byte("x"), 0)
	s.layer.RemoveXAttr(s.ctx, "f", "security.capability")
	s.Equal(before, s.coord.Stats().PendingOps)
}

// TestListXAttrAndAccessOfDeferredFile: listxattr and access on a file that
// exists only in the overlay answer from it; a pending xattr change of a
// server file is merged over the server's list.
func (s *LayerSuite) TestListXAttrAndAccessOfDeferredFile() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, st := s.layer.Create(s.ctx, "dir", "f", 0, 0o100640)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.SetXAttr(s.ctx, "dir/f", "user.a", []byte("1"), 0))

	names, st := s.layer.ListXAttr(s.ctx, "dir/f")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal([]string{"user.a"}, names)

	s.Equal(proto.FsError_FS_OK, s.layer.Access(s.ctx, "dir/f", 6), "owner rw-")
	s.Equal(proto.FsError_FS_EACCES, s.layer.Access(s.ctx, "dir/f", 1), "no owner x")
	s.Equal(proto.FsError_FS_OK, s.layer.Access(s.ctx, "dir/f", 0), "F_OK")
}

// TestRmdirOfNonEmptyDirIsRefusedLocally: a deferred rmdir must answer like
// the filesystem would. git probes "rmdir if empty" on ref directories and
// expects ENOTEMPTY; deferring it blindly reported success, the server then
// refused it and quarantined it with every later op beneath it.
func (s *LayerSuite) TestRmdirOfNonEmptyDirIsRefusedLocally() {
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, err = s.fs.Mkdir(s.ctx, "dir/sub", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	s.writeInner("dir/sub/x", []byte("on the server"))
	s.grant("dir")

	s.Equal(proto.FsError_FS_ENOTEMPTY, s.layer.Rmdir(s.ctx, "dir/sub"), "server child")
	s.Equal(proto.FsError_FS_ENOENT, s.layer.Rmdir(s.ctx, "dir/none"))
	_, _, st := s.layer.Create(s.ctx, "dir", "new", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(proto.FsError_FS_ENOTDIR, s.layer.Rmdir(s.ctx, "dir/new"))
	ops, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	for _, op := range ops {
		s.NotEqual(wal.OpRmdir, op.Kind, "a refused rmdir is not recorded")
	}

	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "dir/sub/x"))
	s.Equal(proto.FsError_FS_OK, s.layer.Rmdir(s.ctx, "dir/sub"), "empty once the pending unlink is merged")
}

// fsyncPathSpy stands in for the server's FsyncPath: it records each call and
// how many WAL ops had been flushed at that moment. (The fake Apply stream
// does not materialise ops in the inner memfs, so it answers itself.)
type fsyncPathSpy struct {
	backend.PassthroughBackend
	sent       func() int
	calls      []string
	sentAtCall []int
}

func (s *fsyncPathSpy) FsyncPath(ctx context.Context, path string, datasync bool) proto.FsError {
	s.calls = append(s.calls, path)
	s.sentAtCall = append(s.sentAtCall, s.sent())
	return proto.FsError_FS_OK // stands in for the server's fsync
}

func (s *LayerSuite) spyLayer() (backend.FileSystemBackend, *fsyncPathSpy) {
	spy := &fsyncPathSpy{PassthroughBackend: backend.PassthroughBackend{Inner: s.fs}, sent: func() int { return len(s.sentOps()) }}
	return wal.NewLayer(spy, s.mgr, s.coord), spy
}

// TestFsyncOfDeferredFileReachesServerDisk: fsync on an overlay-created file
// flushes the WAL and then has the server fsync the file. A flush alone left
// the data in the server's page cache (Apply never fsyncs), so fsync returned
// success while a server crash could still lose it. The barrier also runs
// when the WAL is already empty (a background flush applied the data).
func (s *LayerSuite) TestFsyncOfDeferredFileReachesServerDisk() {
	layer, spy := s.spyLayer()
	s.grant("dir")
	_, err := layer.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	fh, _, err := layer.Create(s.ctx, "dir", "f", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, err = layer.Write(s.ctx, fh, 0, []byte("committed"))
	s.Require().Equal(proto.FsError_FS_OK, err)

	s.Require().Equal(proto.FsError_FS_OK, layer.Fsync(s.ctx, fh, 0))
	s.Equal([]string{"dir/f"}, spy.calls, "the server fsyncs the file")
	s.Positive(spy.sentAtCall[0], "after the WAL was flushed")

	// Already flushed: the WAL is empty, but fsync must still reach the disk.
	s.Require().Equal(proto.FsError_FS_OK, layer.Fsync(s.ctx, fh, 0))
	s.Equal([]string{"dir/f", "dir/f"}, spy.calls)
}

// TestFsyncPathFlushesFirst: fsync(2) on a directory covers the creates
// deferred beneath it, so the WAL is flushed before the server syncs the dir.
func (s *LayerSuite) TestFsyncPathFlushesFirst() {
	layer, spy := s.spyLayer()
	s.grant("dir")
	_, err := layer.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, err = layer.Create(s.ctx, "dir", "f", 0, 0o100644)
	s.Require().Equal(proto.FsError_FS_OK, err)
	s.Require().Empty(s.sentOps(), "nothing flushed yet")

	s.Require().Equal(proto.FsError_FS_OK, layer.FsyncPath(s.ctx, "dir", false))
	s.Equal([]string{"dir"}, spy.calls)
	s.Positive(spy.sentAtCall[0], "the deferred mkdir/create were flushed before the dir fsync")
}

// TestDeferredXattrValueOwnsItsBytes: go-fuse reuses a request buffer for the
// next request, so a deferred setxattr must own a copy of its value. It used
// to alias the caller's buffer: the next request overwrote the pending value,
// and the flush wrote that other request's bytes to the server (found while
// fixing #266 — an XATTR_CREATE refused with EEXIST still landed its value).
func (s *LayerSuite) TestDeferredXattrValueOwnsItsBytes() {
	s.grant("dir")
	_, err := s.fs.Mkdir(s.ctx, "dir", 0o40755)
	s.Require().Equal(proto.FsError_FS_OK, err)
	_, _, st := s.layer.Create(s.ctx, "dir", "f", 0, 0o644)
	s.Require().Equal(proto.FsError_FS_OK, st)
	buf := []byte("v1")
	s.Require().Equal(proto.FsError_FS_OK, s.layer.SetXAttr(s.ctx, "dir/f", "user.k", buf, 0))
	copy(buf, "ZZ") // the buffer is reused for the next request

	val, st := s.layer.GetXAttr(s.ctx, "dir/f", "user.k")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal("v1", string(val), "pending value in the overlay")
	ops, rerr := s.log.Replay(0)
	s.Require().NoError(rerr)
	var logged []byte
	for _, op := range ops {
		if op.Kind == wal.OpSetXAttr {
			logged = op.XattrValue
		}
	}
	s.Equal("v1", string(logged), "value recorded in the log (what the flush replays)")
}

// nsRecorder is an inner backend that records deferred-namespace notifications.
type nsRecorder struct {
	backend.FileSystemBackend
	events []string
}

func (r *nsRecorder) DeferredRename(o, n string) { r.events = append(r.events, "rename "+o+" "+n) }
func (r *nsRecorder) DeferredUnlink(p string)    { r.events = append(r.events, "unlink "+p) }

// TestDeferredNamespaceOpsNotifyInner (#279): the renames and unlinks the WAL
// defers are announced to the inner layers, whose open handles must follow
// them; synchronous ones reach the inner layers as calls instead.
func (s *LayerSuite) TestDeferredNamespaceOpsNotifyInner() {
	rec := &nsRecorder{FileSystemBackend: s.fs}
	s.layer = wal.NewLayer(rec, s.mgr, s.coord)
	for _, n := range []string{"server", "sync"} {
		_, _, st := s.fs.Create(s.ctx, "", n, uint32(syscall.O_WRONLY), 0o644)
		s.Require().Equal(proto.FsError_FS_OK, st)
	}
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "sync")) // not delegated: an inner call
	s.Empty(rec.events, "a synchronous unlink reaches the inner layers as a call")

	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})
	_, _, st := s.layer.Create(s.ctx, "", "a", uint32(syscall.O_WRONLY), 0o644) // overlay-owned
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Rename(s.ctx, "a", "b", 0)) // deferred
	s.Require().Equal(proto.FsError_FS_OK, s.layer.Unlink(s.ctx, "server"))    // deferred
	s.Equal([]string{"rename a b", "unlink server"}, rec.events)
}

// TestSetAttrOnQuarantinedPathGoesSynchronous (#296): a mutation of a poisoned
// path while the grant is still held reaches the inner backend instead of
// retrying the quarantine refusal forever.
func (s *LayerSuite) TestSetAttrOnQuarantinedPathGoesSynchronous() {
	_, mst := s.fs.Mkdir(s.ctx, "bad", 0o755)
	s.Require().Equal(proto.FsError_FS_OK, mst)
	q, err := wal.OpenQuarantine(filepath.Join(s.T().TempDir(), wal.QuarantineFile))
	s.Require().NoError(err)
	s.Require().NoError(q.Add([]wal.QuarantinedOp{{Op: wal.Op{Kind: wal.OpMkdir, Path: "bad"}, Reason: "refused"}}))
	s.coord = wal.NewCoordinator(s.mgr, s.log, s.ovl, wal.WithQuarantine(q))
	s.layer = wal.NewLayer(s.fs, s.mgr, s.coord)
	s.mgr.Apply(&proto.DelegationGrant{GrantedRoot: "."})

	done := make(chan proto.FsError, 1)
	go func() {
		_, st := s.layer.SetAttr(s.ctx, "bad", backend.SetAttrIn{Valid: backend.FATTR_MODE, Mode: 0o700})
		done <- st
	}()
	select {
	case st := <-done:
		s.Equal(proto.FsError_FS_OK, st)
	case <-time.After(5 * time.Second):
		s.FailNow("SetAttr never returned: it spins on the quarantine refusal (#296)")
	}
	a, st := s.fs.Stat(s.ctx, "bad")
	s.Require().Equal(proto.FsError_FS_OK, st)
	s.Equal(uint32(0o700), a.Mode&0o777, "applied synchronously to the inner backend")
}
