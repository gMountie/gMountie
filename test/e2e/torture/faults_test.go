package torture

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	serverconfig "go.gmountie.dev/gmountie/pkg/server/config"
	"go.gmountie.dev/gmountie/test/e2e/utils"
)

// The fault scenarios check the promises of docs/design/promises.md: two
// clients, each on a line of its own, work on one volume while lines are cut
// and the server crashes at random moments, also in the middle of an
// operation. Files stay open across operations, renames and deletions.
//
// Operations run one at a time, so there is one right answer. A cut shorter
// than the grace period must not show at all. Around a server crash, an
// operation may fail, but only into one of the states outcomes lists.

const (
	faultGrace     = 20 * time.Second
	faultMaxCut    = 1500 * time.Millisecond
	faultConverge  = 15 * time.Second
	faultMaxHandle = 6
)

// held is a file a program keeps open.
type held struct {
	id     int
	mt     int
	f      *os.File
	n      *node  // the file itself, whatever its name is now
	opened string // the name it was opened under
	name   string // the name its client knows it by
	dirty  bool   // written since the last fsync
	synced []byte // the contents before the first write since then
	// crashed: the server crashed while the file was open.
	crashed bool
}

func (h *held) String() string { return fmt.Sprintf("h%d(%s)", h.id, h.opened) }

type faultRunner struct {
	*runner
	e       *env
	proxies []*utils.TCPProxy
	crashes bool
	handles []*held
	nextID  int
	// fault is closed when the running fault is over; nil when there is none.
	fault    chan struct{}
	faultErr error
	crashing bool // the running fault is a server crash
}

func (s *TortureSuite) newFaultRunner(policy string, crashes bool) (*faultRunner, func()) {
	r := s.Require()
	e := s.newEnv(policy, utils.WithProxy(), utils.WithSessionGracePeriod(faultGrace))
	proxyB, err := utils.NewTCPProxy(e.ctx.GetEndpoint())
	r.NoError(err)
	s.T().Cleanup(func() { _ = proxyB.Close() })
	cache := s.cacheCfg()
	sib, err := e.ctx.NewSiblingClientVia(proxyB, &cache)
	r.NoError(err)
	v := utils.NewTestVolumeWithExistingSrc(s.T(), e.volume, e.src)
	r.NoError(sib.SingleVolumeMounter.Mount(e.volume, v.GetMountPath()))
	closed := false
	unmountB := func() {
		if !closed {
			closed = true
			_ = sib.SingleVolumeMounter.Unmount(e.volume)
			_ = sib.Close()
		}
	}
	s.T().Cleanup(unmountB)
	fr := &faultRunner{
		runner:  s.newRunner([]mount{e.first, {name: "B", root: v.GetMountPath()}}, false),
		e:       e,
		proxies: []*utils.TCPProxy{e.ctx.Proxy(), proxyB},
		crashes: crashes,
	}
	// Runs before the unmounts: a failed run must not leave a cut line or an
	// open file behind.
	s.T().Cleanup(func() {
		if fr.fault != nil {
			<-fr.fault
		}
		for _, h := range fr.handles {
			_ = h.f.Close()
		}
	})
	return fr, unmountB
}

// strict reports whether a known gap is included: GMOUNTIE_TORTURE_STRICT is 1
// for all, or a list of "moved" (another client took the name of an open file
// away), "linked" (open files with several names) and "size" (new data cut at
// an old size).
func strict(gap string) bool {
	v := os.Getenv("GMOUNTIE_TORTURE_STRICT")
	return v == "1" || slices.Contains(strings.Split(v, ","), gap)
}

func (fr *faultRunner) note(format string, a ...any) {
	fr.log = append(fr.log, fmt.Sprintf(format, a...))
}

// startFault cuts a line or crashes the server shortly after it returns, so
// that the fault falls somewhere into the next operations.
func (fr *faultRunner) startFault() {
	delay := time.Duration(fr.r.IntN(40)) * time.Millisecond
	fr.fault = make(chan struct{})
	if fr.crashes && fr.r.IntN(2) == 0 {
		fr.crashing = true
		for _, h := range fr.handles {
			h.crashed = true
		}
		fr.note("--- server crash in %v", delay)
		go func() {
			defer close(fr.fault)
			time.Sleep(delay)
			fr.faultErr = fr.e.ctx.RestartServerCrash()
		}()
		return
	}
	who := fr.r.IntN(len(fr.proxies))
	length := time.Duration(fr.r.Int64N(int64(faultMaxCut)))
	fr.note("--- line of %s cut in %v for %v", fr.mounts[who].name, delay, length)
	go func() {
		defer close(fr.fault)
		time.Sleep(delay)
		fr.proxies[who].Sever()
		time.Sleep(length)
		fr.proxies[who].Restore()
	}()
}

// endFault waits for the running fault (wait) or notices that it is over.
func (fr *faultRunner) endFault(wait bool) {
	if fr.fault == nil {
		return
	}
	if !wait {
		select {
		case <-fr.fault:
		default:
			return
		}
	}
	<-fr.fault
	fr.fault, fr.crashing = nil, false
	if fr.faultErr != nil {
		fr.fail("fault injection: %v", fr.faultErr)
	}
}

func (fr *faultRunner) run(n int) {
	for i := range n {
		fr.endFault(false)
		if fr.fault == nil && fr.r.IntN(6) == 0 {
			fr.startFault()
		}
		if fr.r.IntN(2) == 0 {
			fr.pathStep(i)
		} else {
			fr.handleStep(i)
		}
	}
	fr.endFault(true)
	for len(fr.handles) > 0 {
		h := fr.handles[0]
		fr.syncHandle(h)
		fr.checkHandle(h)
		fr.closeSynced(h)
	}
	for mt := range fr.mounts {
		fr.converge(mt, fr.m.sorted(func(string, *node) bool { return true }), nil)
	}
	fr.verifyMounts("end")
}

// pathStep runs one generated operation and requires both mounts to show it.
func (fr *faultRunner) pathStep(i int) {
	o := gen(fr.r, fr.m)
	for o.kind == opRenameOpen || o.kind == opPunch { // handleStep keeps files open instead
		o = gen(fr.r, fr.m)
	}
	mt := fr.r.IntN(len(fr.mounts))
	// Another client sees written data once it is synced, not before.
	for _, h := range fr.handles {
		if h.dirty && (h.n == fr.m.m[o.p] || o.dst != "" && h.n == fr.m.m[o.dst]) {
			fr.syncHandle(h)
		}
	}
	fr.note("#%d %s: %s", i, fr.mounts[mt].name, o)
	before := fr.m.subset(o.touched()).clone()
	crashing := fr.crashing
	err := exec(fr.mounts[mt].root, o)
	if err != nil && !refusedLink(o, err) {
		if !crashing {
			fr.fail("%s failed on %s: %v\n%s", o, fr.mounts[mt].name, err, ancestry(fr.mounts[mt].root, o.touched()))
		}
		fr.note("    failed: %v", err)
		fr.endFault(true)
		fr.adopt(o, before)
	} else if err == nil {
		fr.applyCrashed(mt, o, crashing)
	}
	for mt := range fr.mounts {
		fr.converge(mt, o.touched(), before)
	}
	fr.dropMoved(mt, o)
}

// dropMoved closes the files whose name was taken away by another client, or
// that has or had several names. gMountie knows an open file by its name, so it
// loses track of these; see "Known gaps" in docs/design/promises.md.
// Strict mode keeps them open.
func (fr *faultRunner) dropMoved(mt int, o op) {
	for _, h := range append([]*held(nil), fr.handles...) {
		if fr.m.m[h.name] == h.n && !h.n.linked {
			continue
		}
		if h.mt == mt && !h.n.linked {
			switch {
			case o.kind == opRenameFile && h.name == o.p:
				h.name = o.dst
			case o.kind == opRenameDir && strings.HasPrefix(h.name, o.p+"/"):
				h.name = o.dst + strings.TrimPrefix(h.name, o.p)
			}
			continue
		}
		gap := "moved"
		if h.n.linked {
			gap = "linked"
		}
		if strict(gap) {
			continue
		}
		dirty := h.dirty
		h.dirty = false
		err := fr.closeHandle(h)
		fr.note("    %s closed: known gap (dirty: %v, error: %v)", h, dirty, err)
		if dirty && err != nil {
			fr.adoptLostWrite(h, err)
		}
	}
}

// applyCrashed applies a successful operation. An append that ran into a crash
// may be in the file twice.
func (fr *faultRunner) applyCrashed(mt int, o op, crashing bool) {
	fr.m.apply(o)
	if !crashing || o.kind != opAppend {
		return
	}
	n := fr.m.m[o.p]
	twice := append(bytes.Clone(n.data), o.data...)
	b, err := os.ReadFile(filepath.Join(fr.mounts[mt].root, filepath.FromSlash(o.p)))
	if err == nil && bytes.Equal(b, twice) {
		fr.note("    appended twice")
		n.data = twice
	}
}

// adoptLostWrite: closing h reported that its last writes were not stored. That
// is only allowed after a server crash (a known gap), and the file then holds
// the bytes from before or from after them.
func (fr *faultRunner) adoptLostWrite(h *held, cause error) {
	if !h.crashed {
		fr.fail("close of %s failed without a server crash: %v", h, cause)
	}
	names := fr.m.sorted(func(_ string, n *node) bool { return n == h.n })
	if len(names) == 0 {
		return // nobody can look anymore, except through another open file
	}
	fr.endFault(true)
	var why string
	for end := time.Now().Add(faultConverge); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		got := observe(fr.mounts[0].root, names[:1])
		if why = diff(got, observe(fr.mounts[1].root, names[:1]), 5); why != "" {
			continue
		}
		if why = diff(got, observe(fr.e.src, names[:1]), 5); why != "" {
			continue
		}
		n := got.m[names[0]]
		if n == nil {
			why = "the file is gone"
			continue
		}
		for i, b := range n.data {
			old := i < len(h.synced) && b == h.synced[i]
			if !old && (i >= len(h.n.data) || b != h.n.data[i]) {
				fr.fail("%s after a lost write: byte %d is neither the old nor the new one", names[0], i)
			}
		}
		if len(n.data) < min(len(h.synced), len(h.n.data)) {
			fr.fail("%s after a lost write: %d bytes, had %d", names[0], len(n.data), len(h.synced))
		}
		h.n.data = n.data
		return
	}
	fr.fail("%s after a lost write: no agreement: %s", names[0], why)
}

// adopt finds out what an operation that failed in a crash did: nothing, all,
// or for the ones that take several steps, a part. Everyone must agree on it.
func (fr *faultRunner) adopt(o op, before *model) {
	var why string
	for end := time.Now().Add(faultConverge); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		got := observe(fr.mounts[0].root, o.touched())
		if why = diff(got, observe(fr.mounts[1].root, o.touched()), 5); why != "" {
			why = "the mounts differ: " + why
			continue
		}
		// Both may still answer from their caches: the server decides.
		if why = diff(got, observe(fr.e.src, o.touched()), 5); why != "" {
			why = "a mount and the server differ: " + why
			continue
		}
		if why = diff(before, got, 5); why == "" {
			return
		}
		why = "not the old state: " + why
		done := func(ops ...op) bool {
			m := before.clone()
			for _, o := range ops {
				m.apply(o)
			}
			if diff(m.subset(o.touched()), got, 1) != "" {
				return false
			}
			for _, o := range ops {
				fr.m.apply(o)
			}
			return true
		}
		if done(o) || o.kind == opAppend && done(o, o) {
			return
		}
		if n := got.m[o.p]; o.kind == opWrite && n != nil && !n.dir && bytes.HasPrefix(o.data, n.data) {
			part := o
			part.data = n.data
			if done(part) {
				return
			}
		}
	}
	fr.fail("%s failed in a crash and left neither the old nor the new state: %s", o, why)
}

// converge waits until a mount shows the model's state of paths. Until then it
// may show the old state of a file, but never anything else (a known gap, so
// only checked in strict mode).
func (fr *faultRunner) converge(mt int, paths []string, before *model) {
	want := fr.m.subset(paths)
	deadline := time.Now().Add(faultConverge)
	for {
		got := observe(fr.mounts[mt].root, paths)
		d := diff(want, got, 5)
		if d == "" {
			return
		}
		if before != nil && strict("size") { // known gap: new data cut at an old size
			for _, p := range paths {
				g, w, b := got.m[p], want.m[p], before.m[p]
				if g == nil || g.dir || g.link != "" || bytes.HasPrefix(g.data, []byte("unreadable: ")) || w == nil || w.dir || w.link != "" {
					continue
				}
				if !bytes.Equal(g.data, w.data) && (b == nil || !bytes.Equal(g.data, b.data)) {
					fr.fail("mount %s showed %s with contents it never had: %s", fr.mounts[mt].name, p, d)
				}
			}
		}
		if time.Now().After(deadline) {
			fr.fail("mount %s did not converge:\n%s\n%s", fr.mounts[mt].name, d, ancestry(fr.mounts[mt].root, paths))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// handleStep opens, uses or closes a file that stays open.
func (fr *faultRunner) handleStep(i int) {
	files := fr.m.sorted(func(_ string, n *node) bool {
		return !n.dir && n.link == "" && (!n.linked || strict("linked"))
	})
	if len(fr.handles) == 0 || len(fr.handles) < faultMaxHandle && fr.r.IntN(4) == 0 {
		if len(files) == 0 {
			return
		}
		p, mt := files[fr.r.IntN(len(files))], fr.r.IntN(len(fr.mounts))
		fr.syncNode(fr.m.m[p], nil)
		fr.nextID++
		h := &held{id: fr.nextID, mt: mt, n: fr.m.m[p], opened: p, name: p}
		fr.note("#%d %s: open %s", i, fr.mounts[mt].name, h)
		crashing := fr.crashing
		f, err := os.OpenFile(filepath.Join(fr.mounts[mt].root, filepath.FromSlash(p)), os.O_RDWR, 0)
		if err != nil {
			fr.fail("open %s: %v", p, err)
		}
		h.f, h.crashed = f, crashing
		fr.handles = append(fr.handles, h)
		return
	}
	h := fr.handles[fr.r.IntN(len(fr.handles))]
	who := fr.mounts[h.mt].name
	switch fr.r.IntN(5) {
	case 0:
		fr.note("#%d %s: close %s", i, who, h)
		fr.syncHandle(h)
		fr.closeSynced(h)
	case 1:
		fr.note("#%d %s: read %s", i, who, h)
		fr.checkHandle(h)
	case 2:
		size := int64(fr.r.IntN(len(h.n.data) + 4097))
		fr.note("#%d %s: ftruncate %s %d", i, who, h, size)
		fr.syncNode(h.n, h)
		if !slices.Contains(fr.handles, h) {
			return // lost while waiting for the others' writes
		}
		if fr.lost(h, h.f.Truncate(size)) {
			return
		}
		h.touch()
		h.n.resize(size)
		fr.readBack(h)
	default:
		b := make([]byte, 1+fr.r.IntN(8192))
		for i := range b {
			b[i] = byte(fr.r.Uint32())
		}
		off := int64(fr.r.IntN(len(h.n.data) + 1))
		fr.note("#%d %s: write %s [%d,+%d)", i, who, h, off, len(b))
		fr.syncNode(h.n, h)
		if !slices.Contains(fr.handles, h) {
			return // lost while waiting for the others' writes
		}
		if _, err := h.f.WriteAt(b, off); fr.lost(h, err) {
			return
		}
		h.touch()
		if end := off + int64(len(b)); end > int64(len(h.n.data)) {
			h.n.resize(end)
		}
		copy(h.n.data[off:], b)
		fr.readBack(h)
		if fr.r.IntN(2) == 0 {
			fr.syncHandle(h)
		}
	}
}

// touch marks h as written, keeping the contents from before.
func (h *held) touch() {
	if !h.dirty {
		h.dirty, h.synced = true, bytes.Clone(h.n.data)
	}
}

// readBack: a program sees its own write at once, so there is no waiting here.
// Not after every write, because reading makes the client send what it buffers.
func (fr *faultRunner) readBack(h *held) {
	if fr.r.IntN(3) != 0 {
		return
	}
	buf := make([]byte, len(h.n.data)+1)
	n, err := h.f.ReadAt(buf, 0)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if fr.lost(h, err) {
		return
	}
	if !bytes.Equal(buf[:n], h.n.data) {
		first, last := firstDiff(h.n.data, buf[:n])
		fr.fail("%s does not read back its own write (want %d bytes, got %d, differing bytes %d to %d)", h, len(h.n.data), n, first, last)
	}
}

// syncNode makes what other open files wrote to n visible to everyone.
func (fr *faultRunner) syncNode(n *node, except *held) {
	for _, h := range append([]*held(nil), fr.handles...) {
		if h != except && h.n == n && h.dirty {
			fr.syncHandle(h)
		}
	}
	if except != nil { // and what they wrote must have reached this client
		fr.checkHandle(except)
	}
}

// syncHandle fsyncs h; then the data is on the server's disk.
func (fr *faultRunner) syncHandle(h *held) {
	if !h.dirty {
		return
	}
	fr.note("    fsync %s", h)
	if fr.lost(h, h.f.Sync()) {
		return
	}
	h.dirty = false
	for _, p := range fr.m.sorted(func(_ string, n *node) bool { return n == h.n }) {
		b, err := os.ReadFile(filepath.Join(fr.e.src, filepath.FromSlash(p)))
		if err != nil || !bytes.Equal(b, h.n.data) {
			first, last := firstDiff(h.n.data, b)
			fr.fail("fsync of %s returned, but %s on the server differs (err %v, want %d bytes, got %d, differing bytes %d to %d)",
				h, p, err, len(h.n.data), len(b), first, last)
		}
	}
}

// checkHandle: an open file shows the contents of the file it was opened on.
func (fr *faultRunner) checkHandle(h *held) {
	deadline := time.Now().Add(faultConverge)
	for {
		buf := make([]byte, len(h.n.data)+1)
		n, err := h.f.ReadAt(buf, 0)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if fr.lost(h, err) {
			return
		}
		if bytes.Equal(buf[:n], h.n.data) {
			return
		}
		if time.Now().After(deadline) {
			first, last := firstDiff(h.n.data, buf[:n])
			fr.fail("%s on %s reads other contents than its file has (want %d bytes, got %d, differing bytes %d to %d)",
				h, fr.mounts[h.mt].name, len(h.n.data), n, first, last)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// lost handles an error from an open file. Only one is allowed: a file that
// has no name anymore does not survive a server crash.
func (fr *faultRunner) lost(h *held, err error) bool {
	if err == nil {
		return false
	}
	named := len(fr.m.sorted(func(_ string, n *node) bool { return n == h.n })) > 0
	if !h.crashed || named {
		fr.fail("%s on %s failed: %v (file still has a name: %v, server crashed since open: %v)",
			h, fr.mounts[h.mt].name, err, named, h.crashed)
	}
	fr.note("    %s lost: %v", h, err)
	h.dirty = false
	_ = fr.closeHandle(h) // the program knows already
	return true
}

// closeHandle closes h and reports the error close gave.
func (fr *faultRunner) closeHandle(h *held) error {
	fr.handles = slices.DeleteFunc(fr.handles, func(o *held) bool { return o == h })
	return h.f.Close()
}

// closeSynced closes h, whose writes are all on the server already.
func (fr *faultRunner) closeSynced(h *held) {
	if slices.Contains(fr.handles, h) { // else it was lost
		fr.lost(h, fr.closeHandle(h))
	}
}

func (n *node) resize(size int64) {
	if size <= int64(len(n.data)) {
		n.data = n.data[:size:size]
		return
	}
	n.data = append(n.data, make([]byte, size-int64(len(n.data)))...)
}

// clone copies m, keeping two names of one file one file.
func (m *model) clone() *model {
	out, seen := newModel(), map[*node]*node{}
	for p, n := range m.m {
		if seen[n] == nil {
			c := *n
			c.data = bytes.Clone(n.data)
			seen[n] = &c
		}
		out.m[p] = seen[n]
	}
	return out
}

func (s *TortureSuite) testFaults(policy string, crashes bool) {
	fr, unmountB := s.newFaultRunner(policy, crashes)
	fr.run(opsBudget(150))
	unmountB()
	s.Require().NoError(fr.e.ctx.UnmountVolume(fr.e.ctx.GetVolumes()[0]))
	fr.verifyServer(fr.e.src)
}

func (s *TortureSuite) TestFaultsCutLines() { s.testFaults(serverconfig.DelegationPolicyOff, false) }
func (s *TortureSuite) TestFaultsCrashes()  { s.testFaults(serverconfig.DelegationPolicyOff, true) }
func (s *TortureSuite) TestFaultsCutLinesWAL() {
	s.testFaults(serverconfig.DelegationPolicyExclusive, false)
}
func (s *TortureSuite) TestFaultsCrashesWAL() {
	s.testFaults(serverconfig.DelegationPolicyExclusive, true)
}
