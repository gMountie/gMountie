package cache

import (
	"slices"
	"sync"
	"sync/atomic"

	"go.gmountie.dev/gmountie/pkg/client/backend"
	"go.gmountie.dev/gmountie/pkg/proto"
)

// cachedHandle wraps an inner backend.FileHandle returned by the inner
// FileSystemBackend.Open or Create. The cache decorator returns
// these to the go-fuse adapter layer; per-handle ops (Read, Write,
// Release, Flush, Fsync, Allocate, locks) pass through to the inner
// backend with the wrapper unwrapping itself first.
//
// path is the file's CURRENT path — set at open and moved by renames while
// the handle is open (cachedBackend.open) — so chunk/attr keys follow the
// file. A detached path (the file was unlinked or replaced while open) names
// nothing of this file's any more: the handle bypasses the cache.
type cachedHandle struct {
	inner backend.FileHandle
	path  *backend.LivePath

	// unflushed is set while the handle may hold writes the server has not
	// seen (see attrCache.unflushed).
	unflushed atomic.Bool

	// Sequential-read detection for prefetch over-read (cachedBackend.Read).
	// A caching FUSE fs rarely sees the kernel fan reads out concurrently, so a
	// small mutex over the heuristic counters is cheap and keeps -race clean.
	// seqMu also guards fetches.
	seqMu   sync.Mutex
	seqLast int // last chunk index read (-1 = none yet)
	seqRun  int // consecutive in-order reads

	// fetches are the chunk ranges being read from the server right now. A read
	// that needs one of those chunks waits for it instead of asking twice: the
	// kernel reads ahead in parallel pieces much smaller than a chunk.
	fetches []*chunkFetch
}

// newCachedHandle wraps an inner handle.
func newCachedHandle(inner backend.FileHandle, path string) *cachedHandle {
	return &cachedHandle{inner: inner, path: backend.NewLivePath(path).Of(backend.HandleID(inner)), seqLast: -1}
}

// recordRead notes a read at chunkIndex and reports whether access has been
// sequential for at least `threshold` reads — the signal to prefetch a span on
// a miss. Gating on this keeps random reads from amplifying bandwidth W×.
func (h *cachedHandle) recordRead(chunkIndex, threshold int) (prefetch bool) {
	h.seqMu.Lock()
	defer h.seqMu.Unlock()
	switch chunkIndex {
	case h.seqLast + 1:
		h.seqRun++
	case h.seqLast:
		// re-read of the same chunk; leave the streak unchanged
	default:
		h.seqRun = 1
	}
	h.seqLast = chunkIndex
	return h.seqRun >= threshold
}

// chunkFetch is a read of the chunks [start, end) that is under way.
type chunkFetch struct {
	start, end int
	done       chan struct{}
	st         proto.FsError // valid once done is closed
}

// claimFetch returns the fetch that already covers chunk (running), or registers
// a new one of up to span chunks, which stops short of the next one under way.
// The caller must end a new one with finishFetch.
func (h *cachedHandle) claimFetch(chunk, span int) (running, own *chunkFetch) {
	h.seqMu.Lock()
	defer h.seqMu.Unlock()
	end := chunk + span
	for _, f := range h.fetches {
		if chunk >= f.start && chunk < f.end {
			return f, nil
		}
		if f.start > chunk {
			end = min(end, f.start)
		}
	}
	own = &chunkFetch{start: chunk, end: end, done: make(chan struct{})}
	h.fetches = append(h.fetches, own)
	return nil, own
}

// finishFetch ends f and wakes whoever waits for it.
func (h *cachedHandle) finishFetch(f *chunkFetch, st proto.FsError) {
	h.seqMu.Lock()
	h.fetches = slices.DeleteFunc(h.fetches, func(o *chunkFetch) bool { return o == f })
	h.seqMu.Unlock()
	f.st = st
	close(f.done)
}

// Path returns the path the wrapper was constructed with. This is the
// authoritative path for cache invalidation purposes — it's the path
// the caller passed to Open/Create, not whatever inner.Path() returns.
func (h *cachedHandle) Path() string { return h.path.Get() }

// Unwrap returns the inner handle. backend.BackendClient's resolveHandle
// walks Unwrap chains to find the leaf *grpcFileHandle.
func (h *cachedHandle) Unwrap() backend.FileHandle { return h.inner }

// Detached implements the check behind backend.Detached.
func (h *cachedHandle) Detached() bool { return h.path.Detached() }
