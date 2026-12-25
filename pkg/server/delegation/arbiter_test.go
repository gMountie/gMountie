package delegation

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/watermark"
)

type fakeRecaller struct {
	mu         sync.Mutex
	calls      []string // "owner:root"
	failOn     map[string]bool
	noStreamOn map[string]bool // owners whose recall returns ErrNoStream (unreachable holder)
	block      chan struct{}   // if non-nil, Recall blocks on this channel after recording the call
}

func (f *fakeRecaller) Recall(owner, root string, _ ...uint64) error {
	f.mu.Lock()
	f.calls = append(f.calls, owner+":"+root)
	fail := f.failOn[owner]
	noStream := f.noStreamOn[owner]
	ch := f.block
	f.mu.Unlock()
	if ch != nil {
		<-ch // wait without holding the mutex
	}
	if noStream {
		return fmt.Errorf("%w %s", ErrNoStream, owner)
	}
	if fail {
		return assertErr
	}
	return nil
}

func (f *fakeRecaller) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

var assertErr = errInfo("recall failed")

type errInfo string

func (e errInfo) Error() string { return string(e) }

// recallerFunc is a Recaller adapter for inline callback functions.
type recallerFunc func(owner, root string) error

func (f recallerFunc) Recall(owner, root string, _ ...uint64) error {
	return f(owner, root)
}

// fakeStore is a minimal watermark.Store for arbiter tests. It records
// RevokeGen calls so tests can assert handoff ordering. NextGen is per-key
// so that per-(identity,volume) gen isolation is faithfully represented.
type fakeStore struct {
	watermark.MemGrants
	mu          sync.Mutex
	revokedKeys []watermark.Key
	revokedGens []uint64
	genHi       map[watermark.Key]uint64 // per-key gen counter
}

func newFakeStore() *fakeStore { return &fakeStore{genHi: make(map[watermark.Key]uint64)} }

func (f *fakeStore) Get(k watermark.Key) (watermark.Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var r watermark.Record
	for i, rk := range f.revokedKeys {
		if rk == k {
			r.RevokedGens = append(r.RevokedGens, f.revokedGens[i])
		}
	}
	return r, nil
}
func (f *fakeStore) Advance(_ watermark.Key, _ uint64) error { return nil }
func (f *fakeStore) Close() error                            { return nil }

func (f *fakeStore) RevokeGen(k watermark.Key, gen uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokedKeys = append(f.revokedKeys, k)
	f.revokedGens = append(f.revokedGens, gen)
	return nil
}

func (f *fakeStore) NextGen(k watermark.Key) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.genHi[k]++
	return f.genHi[k], nil
}

func (f *fakeStore) revokedGensCopy() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]uint64, len(f.revokedGens))
	copy(out, f.revokedGens)
	return out
}

func (f *fakeStore) revokedKeysCopy() []watermark.Key {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]watermark.Key, len(f.revokedKeys))
	copy(out, f.revokedKeys)
	return out
}

type ArbiterSuite struct {
	suite.Suite
	clockMu sync.Mutex
	clock   time.Time
}

func TestArbiterSuite(t *testing.T) { suite.Run(t, new(ArbiterSuite)) }

func (s *ArbiterSuite) now() time.Time {
	s.clockMu.Lock()
	defer s.clockMu.Unlock()
	return s.clock
}

func (s *ArbiterSuite) setClock(t time.Time) {
	s.clockMu.Lock()
	s.clock = t
	s.clockMu.Unlock()
}

func (s *ArbiterSuite) advance(d time.Duration) {
	s.clockMu.Lock()
	s.clock = s.clock.Add(d)
	s.clockMu.Unlock()
}

func (s *ArbiterSuite) newArbiter(r Recaller) *Arbiter {
	return s.newArbiterWithStore(r, newFakeStore())
}

func (s *ArbiterSuite) newArbiterWithStore(r Recaller, st watermark.Store) *Arbiter {
	s.setClock(time.Unix(1000, 0))
	return NewArbiter(r, Config{
		Cooldown: cooldownConfig{Base: time.Second, Max: time.Minute, Cap: 256},
	}, s.now, st)
}

// TestVolumeRootGrant: "." requests (and is granted) the whole volume; any
// foreign op anywhere on the volume then recalls the holder.
func (s *ArbiterSuite) TestVolumeRootGrant() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)
	g := a.Request("sessA", WireVolumeRoot, "alice", "vol", "ep")
	s.Equal(WireVolumeRoot, g.GetGrantedRoot())
	s.NotZero(g.GetGen())
	s.Require().NoError(a.OnMutation("sessB", "vol", "anything/at/all"))
	s.Len(fr.calls, 1, "a foreign op anywhere recalls a whole-volume holder")
}

// TestGrantGateDeniesWithRetryHint: the "exclusive" policy's gate refuses a
// grant (with a retry hint, no table entry) while another session is active.
func (s *ArbiterSuite) TestGrantGateDeniesWithRetryHint() {
	others := true
	s.setClock(time.Unix(1000, 0))
	a := NewArbiter(&fakeRecaller{}, Config{
		Cooldown:  cooldownConfig{Base: time.Second, Max: time.Minute, Cap: 256},
		GrantGate: func(owner, volume string) bool { return !others },
	}, s.now, newFakeStore())

	g := a.Request("sessA", "proj", "alice", "vol", "ep")
	s.Empty(g.GetGrantedRoot(), "denied while another session is active")
	s.NotZero(g.GetRetryAfterMs())
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"), "nothing granted, nothing to recall")

	others = false
	g = a.Request("sessA", "proj", "alice", "vol", "ep")
	s.Equal("proj", g.GetGrantedRoot(), "granted once the holder is alone")
}

func (s *ArbiterSuite) TestGrantThenForeignMutationRecalls() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)
	g := a.Request("sessA", "proj", "userA", "vol", "")
	s.Equal("proj", g.GrantedRoot)

	// B mutates inside A's subtree -> A recalled, A's grant dropped.
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"))
	s.Equal([]string{"sessA:proj"}, fr.calls)

	// A's delegation is gone now; B mutating again must NOT recall (no owner).
	fr.calls = nil
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"))
	s.Empty(fr.calls)
}

// TestNoStreamRecallFencesAndHandsOff: when the holder's recall stream is
// gone (ErrNoStream) its session may still be alive — flushing during an
// unmount, or reconnecting — so the contender waits reclaim_wait for it, and
// only then fences its gen (so its un-flushed WAL can never clobber the
// contender) and takes over.
func (s *ArbiterSuite) TestNoStreamRecallFencesAndHandsOff() {
	fr := &fakeRecaller{noStreamOn: map[string]bool{"sessA": true}}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	g := a.Request("sessA", "proj", "alice", "vol", "ep-A")
	s.Require().NotZero(g.Gen)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	s.Require().ErrorIs(a.OnMutationCtx(ctx, "sessB", "vol", "proj/file"), context.DeadlineExceeded,
		"an unreachable holder is given reclaim_wait first")
	s.Empty(st.revokedGensCopy(), "not fenced while it may still flush or reconnect")

	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"),
		"contender must proceed once the holder stayed unreachable")
	s.Require().Contains(st.revokedGensCopy(), g.Gen,
		"unreachable holder's gen must be revoked on contended handoff")
	s.Require().Contains(st.revokedKeysCopy(),
		watermark.Key{Identity: "alice", Volume: "vol", Epoch: "ep-A"},
		"revoke must use the holder's epoch fence key")
	_, _, owned := a.table.ownerOf("vol", "proj/file")
	s.False(owned, "root must be free after handoff")
}

// TestNoGrantDuringItsRecall: the holder asks again while its grant is being
// recalled. Giving it that grant, or a wider one, would outlive the recall.
func (s *ArbiterSuite) TestNoGrantDuringItsRecall() {
	var a *Arbiter
	var during []string
	var named []uint64
	a = s.newArbiterWithStore(gensRecaller(func(_, _ string, gens []uint64) error {
		named = gens
		for _, root := range []string{"proj", "proj/sub", WireVolumeRoot} {
			during = append(during, a.Request("sessA", root, "alice", "vol", "ep-A").GetGrantedRoot())
		}
		s.NotEmpty(a.Request("sessA", "other", "alice", "vol", "ep-A").GetGrantedRoot())
		return nil
	}), newFakeStore())
	g := a.Request("sessA", "proj", "alice", "vol", "ep-A")
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"))
	s.Equal([]string{"", "", ""}, during)
	s.Equal([]uint64{g.Gen}, named, "the recall names the grant that ends")
	s.Equal([]uint64{g.Gen}, a.LostGens("alice", "vol", "ep-A"))
}

// TestHolderBackDuringTheRecallIsRecalled: the holder's stream was gone when the
// recall was sent, but it is back before that counts. It was told that it still
// has the grant, so it must be recalled, not given up on.
func (s *ArbiterSuite) TestHolderBackDuringTheRecallIsRecalled() {
	var a *Arbiter
	calls := 0
	a = s.newArbiterWithStore(gensRecaller(func(string, string, []uint64) error {
		if calls++; calls == 1 {
			a.Reclaim("sessA", "alice", "vol", "ep-A")
			return ErrNoStream
		}
		return nil
	}), newFakeStore())
	a.Request("sessA", "proj", "alice", "vol", "ep-A")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s.Require().NoError(a.OnMutationCtx(ctx, "sessB", "vol", "proj/file"))
	s.Equal(2, calls)
}

// TestHolderBackDuringTheRecallAlsoForWaiters: the same for a request that
// waited for that recall. It must not be refused.
func (s *ArbiterSuite) TestHolderBackDuringTheRecallAlsoForWaiters() {
	var a *Arbiter
	var calls atomic.Int32
	asked, answer := make(chan struct{}), make(chan struct{})
	a = s.newArbiterWithStore(gensRecaller(func(string, string, []uint64) error {
		if calls.Add(1) == 1 {
			close(asked)
			<-answer
			a.Reclaim("sessA", "alice", "vol", "ep-A")
			return ErrNoStream
		}
		time.Sleep(100 * time.Millisecond) // the waiter looks while this one runs
		return nil
	}), newFakeStore())
	a.Request("sessA", "proj", "alice", "vol", "ep-A")
	errs := make(chan error, 2)
	go func() { errs <- a.OnMutation("sessB", "vol", "proj/file") }()
	<-asked
	go func() { errs <- a.OnMutation("sessC", "vol", "proj/other") }()
	time.Sleep(50 * time.Millisecond) // let it join the recall
	close(answer)
	s.NoError(<-errs)
	s.NoError(<-errs)
}

// gensRecaller is a Recaller that sees which grants end.
type gensRecaller func(owner, root string, gens []uint64) error

func (f gensRecaller) Recall(owner, root string, gens ...uint64) error { return f(owner, root, gens) }

// TestUnreachableHolderThatFlushesAndLeavesIsNotFenced: the holder's recall
// stream closed because it is unmounting; it finishes its final flush and
// releases its grant while the contender waits — the contender then proceeds
// without having fenced anything the holder still had to deliver (found
// dogfooding: a contender fenced a holder mid-unmount, 179 files lost).
func (s *ArbiterSuite) TestUnreachableHolderThatFlushesAndLeavesIsNotFenced() {
	fr := &fakeRecaller{noStreamOn: map[string]bool{"sessA": true}}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)
	a.Request("sessA", WireVolumeRoot, "alice", "vol", "ep-A")

	done := make(chan error, 1)
	go func() { done <- a.OnMutation("sessB", "vol", "x") }()
	time.Sleep(3 * dormantPoll)
	s.Require().NoError(a.OnMutation("sessA", "vol", "y"), "the holder's own flush is self-access")
	select {
	case <-done:
		s.FailNow("the contender must wait for the unreachable holder")
	default:
	}
	s.Equal(1, a.ReleaseIdentity("alice", "vol", "ep-A")) // clean unmount
	s.Require().NoError(<-done)
}

// TestNonNoStreamRecallErrorStaysFailClosed: a generic recall error (timeout,
// send failure) is NOT a handoff — the entry stays, the gen is NOT revoked, and
// the contender backs off (EAGAIN). Only an unreachable holder (ErrNoStream)
// triggers the fence-and-hand-off path.
func (s *ArbiterSuite) TestNonNoStreamRecallErrorStaysFailClosed() {
	fr := &fakeRecaller{failOn: map[string]bool{"sessA": true}}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	g := a.Request("sessA", "proj", "alice", "vol", "ep-A")
	s.Require().NotZero(g.Gen)

	s.Require().Error(a.OnMutation("sessB", "vol", "proj/file"),
		"a generic recall failure must fail closed")
	s.Empty(st.revokedGensCopy(), "no revoke on a non-ErrNoStream recall failure")
	owner, _, owned := a.table.ownerOf("vol", "proj/file")
	s.True(owned, "entry must remain after a fail-closed recall")
	s.Equal("sessA", owner)
}

// TestNoStreamHandoffCoalescedContendersProceed: contenders coalescing on an
// unreachable holder all wait like the leader and all proceed once it is
// fenced after reclaim_wait.
func (s *ArbiterSuite) TestNoStreamHandoffCoalescedContendersProceed() {
	block := make(chan struct{})
	fr := &fakeRecaller{noStreamOn: map[string]bool{"sessA": true}, block: block}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)
	a.Request("sessA", "proj", "alice", "vol", "ep-A")

	leaderErr := make(chan error, 1)
	go func() { leaderErr <- a.OnMutation("sessB", "vol", "proj/file") }()
	s.Require().Eventually(func() bool { return fr.callCount() == 1 }, time.Second, 2*time.Millisecond)

	coalescedErr := make(chan error, 1)
	go func() { coalescedErr <- a.OnMutation("sessC", "vol", "proj/other") }()

	close(block) // the no-stream recall completes → holder dormant
	time.Sleep(3 * dormantPoll)
	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(<-leaderErr, "leader must proceed after the fence")
	s.Require().NoError(<-coalescedErr, "coalesced contender must proceed after the fence")
}

// TestRequestEpochKeysFence pins that the delegation gen + revoke fence are
// keyed by the client's wal-epoch (bug #2): a grant requested under epoch
// "ep-A" must revoke under (identity, volume, ep-A), so the fence lands in the
// same namespace the client's Apply stream uses.
func (s *ArbiterSuite) TestRequestEpochKeysFence() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	a.Request("sessA", "proj", "alice", "vol", "ep-A")

	// Foreign contender forces a handoff -> RevokeGen with the entry's epoch.
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"))
	keys := st.revokedKeysCopy()
	s.Require().Len(keys, 1)
	s.Equal(watermark.Key{Identity: "alice", Volume: "vol", Epoch: "ep-A"}, keys[0],
		"revoke fence key must carry the requesting client's wal-epoch")
}

// TestCrossVolumeMutationNeverRecalls: the arbitration domain is (volume,
// path). A delegation on vol1 "proj" must be invisible to traffic on vol2
// "proj/..." — no recall, no error — while same-volume contention still
// recalls.
func (s *ArbiterSuite) TestCrossVolumeMutationNeverRecalls() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)
	g := a.Request("sessA", "proj", "alice", "vol1", "")
	s.Require().Equal("proj", g.GrantedRoot)

	// Same path shape, different volume: unrelated namespace.
	s.Require().NoError(a.OnMutation("sessB", "vol2", "proj/file"))
	s.Empty(fr.calls, "a vol1 delegation must never be recalled by vol2 traffic")

	// Same volume: still recalls.
	s.Require().NoError(a.OnMutation("sessB", "vol1", "proj/file"))
	s.Equal([]string{"sessA:proj"}, fr.calls)
}

func (s *ArbiterSuite) TestSelfMutationNeverRecalls() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "")
	s.Require().NoError(a.OnMutation("sessA", "vol", "proj/file")) // own subtree
	s.Empty(fr.calls)
}

func (s *ArbiterSuite) TestCooldownBlocksImmediateRegrant() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "")
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file")) // recall + trip cooldown on "proj"
	// A re-requests immediately -> denied (cooling).
	g := a.Request("sessA", "proj", "userA", "vol", "")
	s.Empty(g.GrantedRoot)
	s.Positive(g.RetryAfterMs)
}

// TestReleaseSessionLeavesGrantDormant: a reaped session's grant is not freed
// (its WAL identity may hold un-flushed ops). A contender waits for a reclaim;
// past reclaim_wait the grant is fenced (gen revoked) and the contender
// proceeds — no recall is sent to the dead session.
func (s *ArbiterSuite) TestReleaseSessionLeavesGrantDormant() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)
	g := a.Request("sessA", "proj", "userA", "vol", "epA")
	s.Require().Equal("proj", g.GrantedRoot)
	a.ReleaseSession("sessA")
	s.Empty(st.revokedGensCopy(), "a reap alone must not revoke")

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	s.Require().ErrorIs(a.OnMutationCtx(ctx, "sessB", "vol", "proj/x"), context.DeadlineExceeded,
		"inside reclaim_wait the contender waits")

	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"))
	s.Empty(fr.calls, "no recall is sent to a dormant holder")
	s.Equal([]uint64{g.Gen}, st.revokedGensCopy(), "the unreclaimed grant is fenced")
	g2 := a.Request("sessB", "proj", "userB", "vol", "epB")
	s.Equal("proj", g2.GrantedRoot)
}

// TestReclaimEndsDormantWaitThenRecalls: the holder comes back (new session,
// same WAL identity) while a contender waits: the grant is re-bound with the
// SAME gen and the contender recalls the new session — both writers' data
// land in order, nothing is fenced.
func (s *ArbiterSuite) TestReclaimEndsDormantWaitThenRecalls() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)
	g := a.Request("sessA", "proj", "userA", "vol", "epA")
	a.ReleaseSession("sessA")

	done := make(chan error, 1)
	go func() { done <- a.OnMutation("sessB", "vol", "proj/x") }()
	time.Sleep(3 * dormantPoll)
	select {
	case <-done:
		s.FailNow("the contender must wait for the dormant holder")
	default:
	}
	s.Equal(1, a.Reclaim("sessA2", "userA", "vol", "epA"))
	s.Require().NoError(<-done)
	s.Equal([]string{"sessA2:proj"}, fr.calls, "the reclaimed holder is recalled like any live holder")
	s.Equal([]uint64{g.Gen}, st.revokedGensCopy(), "a delivered recall revokes as before")
}

// TestRequestReclaimsSameGen: a returning holder's piggybacked request gets
// its dormant grant back with the same gen (its pending ops stay valid).
func (s *ArbiterSuite) TestRequestReclaimsSameGen() {
	a := s.newArbiter(&fakeRecaller{})
	g := a.Request("sessA", "proj", "userA", "vol", "epA")
	a.ReleaseSession("sessA")
	g2 := a.Request("sessA2", "proj", "userA", "vol", "epA")
	s.Equal("proj", g2.GrantedRoot)
	s.Equal(g.Gen, g2.Gen)
	// A different WAL identity of the same principal is a different holder.
	g3 := a.Request("sessC", "proj", "userA", "vol", "epC")
	s.Empty(g3.GrantedRoot)
}

// TestPersistedGrantsSurviveRestart: a new arbiter on the same store loads
// the grants as dormant — a contender after a server restart cannot proceed
// against the holder's un-flushed WAL without a reclaim or a fence.
func (s *ArbiterSuite) TestPersistedGrantsSurviveRestart() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)
	g := a.Request("sessA", "", "userA", "vol", "epA") // "" = no request
	s.Empty(g.GrantedRoot)
	g = a.Request("sessA", WireVolumeRoot, "userA", "vol", "epA")
	s.Require().Equal(WireVolumeRoot, g.GrantedRoot)
	persisted, err := st.LoadGrants()
	s.Require().NoError(err)
	s.Require().Len(persisted, 1, "the grant is persisted before it is returned")

	b := s.newArbiterWithStore(fr, st) // server restart
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	s.Require().ErrorIs(b.OnMutationCtx(ctx, "sessB", "vol", "any/path"), context.DeadlineExceeded)

	s.Equal(1, b.Reclaim("sessA2", "userA", "vol", "epA"))
	g2 := b.Request("sessA2", WireVolumeRoot, "userA", "vol", "epA")
	s.Equal(g.Gen, g2.Gen, "reclaimed after the restart with the same gen")
}

// TestReturningHolderDoesNotFenceItselfAfterTheWindow: the holder comes back
// AFTER reclaim_wait with nobody else around. Its first RPC (a read, before
// its hello arrived) must not fence its own grant: a not-yet-introduced
// session of the same principal gets helloGrace for its hello.
func (s *ArbiterSuite) TestReturningHolderDoesNotFenceItselfAfterTheWindow() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g := a.Request("sessA", WireVolumeRoot, "userA", "vol", "epA")
	a.ReleaseSession("sessA")
	s.advance(DefaultReclaimWait + time.Minute) // well past the window

	ctx := principal.WithPrincipal(context.Background(), "userA")
	done := make(chan error, 1)
	go func() { done <- a.OnMutationCtx(ctx, "sessA2", "vol", "some/file") }()
	time.Sleep(3 * dormantPoll)
	s.Equal(1, a.Reclaim("sessA2", "userA", "vol", "epA")) // its hello arrives
	s.Require().NoError(<-done)
	s.Empty(st.revokedGensCopy(), "the returning holder must not fence its own grant")
	s.Equal([]uint64{g.Gen}, a.HeldGens("userA", "vol", "epA"))

	// A different principal is never the holder: it fences without waiting.
	a.ReleaseSession("sessA2")
	s.advance(DefaultReclaimWait + time.Minute)
	other := principal.WithPrincipal(context.Background(), "userB")
	s.Require().NoError(a.OnMutationCtx(other, "sessB", "vol", "x"))
	s.Equal([]uint64{g.Gen}, st.revokedGensCopy())
	s.Empty(a.HeldGens("userA", "vol", "epA"))
}

// TestUntaggedGrantFencedAtReap: a grant without a WAL identity can never be
// reclaimed, so a reap fences it at once (no contender waits for nobody).
func (s *ArbiterSuite) TestUntaggedGrantFencedAtReap() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g := a.Request("sessA", "proj", "userA", "vol", "")
	a.ReleaseSession("sessA")
	s.Equal([]uint64{g.Gen}, st.revokedGensCopy())
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"))
}

// TestDormantTTLFencesUncontendedGrant: nobody contends and nobody reclaims:
// after the dormant TTL the grant is fenced and dropped (bounded table).
func (s *ArbiterSuite) TestDormantTTLFencesUncontendedGrant() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g := a.Request("sessA", "proj", "userA", "vol", "epA")
	a.ReleaseSession("sessA")
	s.advance(DefaultDormantTTL + time.Hour)
	s.Require().NoError(a.OnMutation("sessB", "vol", "elsewhere"))
	s.Equal([]uint64{g.Gen}, st.revokedGensCopy())
	persisted, _ := st.LoadGrants()
	s.Empty(persisted)
}

func (s *ArbiterSuite) TestRecallFailurePropagates() {
	fr := &fakeRecaller{failOn: map[string]bool{"sessA": true}}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "")
	s.Error(a.OnMutation("sessB", "vol", "proj/file")) // handler maps to FS_EAGAIN
}

// fakeMetrics records delegation.Metrics calls for assertions.
type fakeMetrics struct {
	grantsActive   []int
	recalls        int
	cooldowns      int
	fences         map[string]int
	recallFailures int
	dormant        []int
}

func (f *fakeMetrics) FenceInc(reason string) {
	if f.fences == nil {
		f.fences = map[string]int{}
	}
	f.fences[reason]++
}
func (f *fakeMetrics) RecallFailureInc()      { f.recallFailures++ }
func (f *fakeMetrics) GrantsDormantSet(n int) { f.dormant = append(f.dormant, n) }

func (f *fakeMetrics) GrantsActiveSet(n int) { f.grantsActive = append(f.grantsActive, n) }
func (f *fakeMetrics) RecallInc()            { f.recalls++ }
func (f *fakeMetrics) CooldownTripInc()      { f.cooldowns++ }

func (s *ArbiterSuite) TestMetricsWiredOnGrantAndRecall() {
	fr := &fakeRecaller{}
	fm := &fakeMetrics{}
	s.setClock(time.Unix(1000, 0))
	a := NewArbiter(fr, Config{
		Cooldown: cooldownConfig{Base: time.Second, Max: time.Minute, Cap: 256},
		Metrics:  fm,
	}, s.now, newFakeStore())

	// Grant to sessA: should emit GrantsActiveSet(1).
	g := a.Request("sessA", "proj", "userA", "vol", "")
	s.Equal("proj", g.GrantedRoot)
	s.Equal([]int{1}, fm.grantsActive, "grant must emit GrantsActiveSet(1)")

	// Foreign mutation from sessB: recall fires, then RecallInc, CooldownTripInc,
	// and GrantsActiveSet(0) (table is now empty after release).
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/file"))
	s.Equal(1, fm.recalls, "exactly one recall")
	s.Equal(1, fm.cooldowns, "exactly one cooldown trip")
	s.Equal([]int{1, 0}, fm.grantsActive, "GrantsActiveSet must end at 0 after recall")
}

func (s *ArbiterSuite) TestMetricsReleaseSession() {
	fr := &fakeRecaller{}
	fm := &fakeMetrics{}
	s.setClock(time.Unix(1000, 0))
	a := NewArbiter(fr, Config{
		Cooldown: cooldownConfig{Base: time.Second, Max: time.Minute, Cap: 256},
		Metrics:  fm,
	}, s.now, newFakeStore())

	a.Request("sessA", "proj", "userA", "vol", "epA")
	fm.grantsActive = nil // reset after grant observation
	a.ReleaseSession("sessA")
	s.Empty(fm.grantsActive, "a dormant grant is still a grant")
	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"))
	s.Equal([]int{0}, fm.grantsActive, "fencing the dormant grant emits GrantsActiveSet(0)")
}

func (s *ArbiterSuite) TestOnMutationFastPathWithoutGrants() {
	// The recaller fails the test if invoked, but that assertion alone is not
	// load-bearing: it also passes via the slow path's empty-table ownerOf
	// (no owner -> no recall, whether or not the fast-path exit fired). The
	// mutex-poisoning probe below is what actually proves the fast path was
	// taken: it holds a.mu from another goroutine and asserts OnMutation
	// still returns (i.e. it never touched the mutex).
	a := NewArbiter(recallerFunc(func(owner, root string) error {
		s.Fail("no recall expected")
		return nil
	}), Config{}, time.Now, newFakeStore())

	locked := make(chan struct{})
	release := make(chan struct{})
	go func() {
		a.mu.Lock()
		close(locked)
		<-release
		a.mu.Unlock()
	}()
	<-locked

	done := make(chan error, 1)
	go func() { done <- a.OnMutation("sess-b", "vol", "some/path") }()
	select {
	case err := <-done:
		s.Require().NoError(err)
	case <-time.After(200 * time.Millisecond):
		s.Fail("OnMutation blocked on a.mu despite zero grants")
	}
	close(release)
}

// TestFastPathNeverSkipsArbitrationDuringFirstGrant pins the 0->1 counter
// publication at the FIRST grant: OnMutation's lock-free fast path must never
// observe grantCount==0 after Request has inserted a grant into the table. A
// stale-zero read there skips arbitration entirely — no recall, no ErrNoStream
// gen-fence — against a live delegation (silent-corruption class, invisible to
// -race because both sides use clean atomics).
//
// The test parks Request deterministically inside the exact window via
// testHookAfterGrantInsert: the hook runs under a.mu AFTER the table insert
// and BEFORE the counter re-derivation. The contender starts OnMutation only
// after the hook has fired (channel edge), so its fast-path Load is
// guaranteed to happen-after the insert:
//
//   - Pre-fix (store-after-insert only): the counter is still 0 inside the
//     window, so the contender fast-paths to nil without a recall while a
//     foreign grant is live in the table — the TOCTOU, reproduced
//     deterministically.
//   - Post-fix (pessimistic +1 floor BEFORE the insert): the floor
//     happens-before the insert, which happens-before the hook edge, which
//     happens-before the contender's Load — it can never read 0, must take
//     the slow path, block on a.mu (held by the parked Request), and recall
//     once the window closes. Zero violations structurally, not
//     statistically.
//
// The oracle is sound because the only way OnMutation can RETURN while
// Request is parked holding a.mu is the lock-free fast path; the slow path
// cannot complete without the mutex. The 200ms grace exists only to let a
// pre-fix fast-path skip express itself; it cannot produce a false positive
// post-fix.
func (s *ArbiterSuite) TestFastPathNeverSkipsArbitrationDuringFirstGrant() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	inserted := make(chan struct{})
	proceed := make(chan struct{})
	a.testHookAfterGrantInsert = func() {
		close(inserted)
		<-proceed
	}

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		a.Request("sess-a", "proj", "alice", "vol", "")
	}()
	// After this receive the FIRST grant is in the table and Request is parked
	// (holding a.mu) before its counter store — the stale-zero window is open.
	<-inserted

	mutDone := make(chan error, 1)
	go func() { mutDone <- a.OnMutation("sess-b", "vol", "proj/file") }()

	var skipErr error
	skipped := false
	select {
	case skipErr = <-mutDone:
		skipped = true
	case <-time.After(200 * time.Millisecond):
		// The contender did not return: it took the slow path and is blocked
		// on a.mu — the counter floor was visible before the insert.
	}
	close(proceed) // close the window; let Request finish and release a.mu
	<-reqDone

	if skipped {
		s.Require().Failf("stale-zero fast-path skip",
			"OnMutation returned (err=%v, recalls=%d) while Request was parked between its table insert and its counter store: the lock-free fast path read a stale zero and skipped arbitration against a live first grant",
			skipErr, fr.callCount())
	}
	s.Require().NoError(<-mutDone)
	s.Equal(1, fr.callCount(), "contender must recall the live first grant via the slow path")
}

func (s *ArbiterSuite) TestConcurrentContendersCoalesce() {
	fr := &fakeRecaller{block: make(chan struct{})}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "")

	var wg sync.WaitGroup
	errs := make([]error, 2)

	// Goroutine #1: triggers the recall; blocks inside Recall on fr.block.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[0] = a.OnMutation("sessB", "vol", "proj/x")
	}()

	// Wait until the recall is in-flight (exactly one call recorded).
	s.Eventually(func() bool {
		return fr.callCount() == 1
	}, time.Second, time.Millisecond)

	// Goroutine #2: contends on the same root while recall #1 is still blocked.
	// It must coalesce onto the in-flight recall (wait on done) and NOT fire a second recall.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[1] = a.OnMutation("sessB", "vol", "proj/x")
	}()

	// Give goroutine #2 a moment to reach the coalesce branch, then unblock recall #1.
	time.Sleep(10 * time.Millisecond)
	close(fr.block)

	wg.Wait()

	s.NoError(errs[0])
	s.NoError(errs[1])
	s.Equal(1, fr.callCount(), "exactly one recall must fire despite two concurrent contenders")
}

// TestConcurrentContendersCoalesceFailure verifies that when the leader's recall
// FAILS, every coalesced waiter also returns a non-nil error — they must NOT
// return nil (safe to proceed) while the root is still foreign-owned.
// This is the C3 coherence fix: prevent coalesced waiters from mutating a
// still-delegated subtree.
func (s *ArbiterSuite) TestConcurrentContendersCoalesceFailure() {
	block := make(chan struct{})
	fr := &fakeRecaller{
		failOn: map[string]bool{"sessA": true},
		block:  block,
	}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "")

	var wg sync.WaitGroup
	errs := make([]error, 2)

	// Goroutine #1: triggers the recall; the recaller blocks then fails.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[0] = a.OnMutation("sessB", "vol", "proj/x")
	}()

	// Wait until the recall is in-flight.
	s.Eventually(func() bool {
		return fr.callCount() == 1
	}, time.Second, time.Millisecond)

	// Goroutine #2: coalesces onto the in-flight (failing) recall.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[1] = a.OnMutation("sessB", "vol", "proj/x")
	}()

	// Give goroutine #2 a moment to enter the coalesce branch, then let the
	// recall fail.
	time.Sleep(10 * time.Millisecond)
	close(block)

	wg.Wait()

	// BOTH goroutines must return non-nil: leader because recall failed;
	// coalesced waiter because the root is still foreign-owned after the failure.
	s.Require().Error(errs[0], "leader must return error on recall failure")
	s.Require().Error(errs[1], "coalesced waiter must also return error when recall failed")
	s.Equal(1, fr.callCount(), "exactly one recall must fire despite two concurrent contenders")
}

// ---------------------------------------------------------------------------
// Gen-fencing tests
// ---------------------------------------------------------------------------

// TestReleaseSessionDefersRevocationToContention is the death-path test: a
// reaped holder's gens are NOT revoked at reap time (it may only be cut off),
// but are revoked — durably, before the contender proceeds — once a
// contender's wait for a reclaim runs out, so a late replay from the dead
// holder is fenced and cannot clobber the new owner.
func (s *ArbiterSuite) TestReleaseSessionDefersRevocationToContention() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	g1 := a.Request("sessA", "dir1", "alice", "vol1", "epA")
	s.Require().NotEmpty(g1.GrantedRoot)
	g2 := a.Request("sessA", "dir2", "alice", "vol2", "epA")
	s.Require().NotEmpty(g2.GrantedRoot)

	a.ReleaseSession("sessA")
	s.Empty(st.revokedGensCopy(), "nothing revoked at reap time")

	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(a.OnMutation("sessB", "vol1", "dir1/f"))
	s.Equal([]uint64{g1.Gen}, st.revokedGensCopy(), "only the contended grant is fenced")
	s.Require().NoError(a.OnMutation("sessB", "vol2", "dir2/f"))
	s.ElementsMatch([]uint64{g1.Gen, g2.Gen}, st.revokedGensCopy())
}

// TestGenMonotoneAndReturnedInGrant verifies that each grant receives a
// distinct, strictly increasing gen and that it is reflected in the returned
// DelegationGrant.Gen field.
func (s *ArbiterSuite) TestGenMonotoneAndReturnedInGrant() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)

	g1 := a.Request("sessA", "dir1", "userA", "vol", "")
	s.Require().NotEmpty(g1.GrantedRoot)
	s.Positive(g1.Gen, "gen must be > 0 (0 is reserved for untagged)")

	g2 := a.Request("sessA", "dir2", "userA", "vol", "")
	s.Require().NotEmpty(g2.GrantedRoot)
	s.Greater(g2.Gen, g1.Gen, "gen must be strictly monotone per grant")
}

// TestGenDeniedGrantDoesNotAdvanceCounter verifies that a cooldown-denied
// Request does not consume a gen slot for the (identity,volume) key.
// Gens are per-(identity,volume): the same principal+volume is used throughout
// so the counter isolation is correctly exercised.
func (s *ArbiterSuite) TestGenDeniedGrantDoesNotAdvanceCounter() {
	fr := &fakeRecaller{}
	a := s.newArbiter(fr)

	// Grant and recall to trip the cooldown on "proj".
	a.Request("sessA", "proj", "userA", "vol", "")
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x")) // recall + trip cooldown

	// Request while cooling — must be denied, gen must not advance (cooldown
	// check fires before NextGen is called, so GenHi for userA/vol stays at 1).
	denied := a.Request("sessA", "proj", "userA", "vol", "")
	s.Empty(denied.GrantedRoot, "must be denied while cooling")
	s.Equal(uint64(0), denied.Gen, "denied grant must carry gen 0")

	// Advance clock past cooldown and verify the next granted gen is
	// sequential with the first (no gap from the denied attempt).
	// Use the same principal+volume so we stay on the same per-key counter.
	s.advance(time.Hour)
	g2 := a.Request("sessB", "proj", "userA", "vol", "")
	s.Require().NotEmpty(g2.GrantedRoot)
	s.Equal(uint64(2), g2.Gen, "second successful grant must be gen 2 (denied didn't consume a slot)")
}

// TestHandoffRevokesGenBeforeContenderProceeds is the critical ordering test:
// after a recall, the revoked gen is durable (stored in the fake store) BEFORE
// the coalesced contender unblocks from rs.done.
func (s *ArbiterSuite) TestHandoffRevokesGenBeforeContenderProceeds() {
	block := make(chan struct{})
	fr := &fakeRecaller{block: block}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	g := a.Request("sessA", "proj", "userA", "myvol", "")
	s.Require().NotEmpty(g.GrantedRoot)
	revokedGen := g.Gen

	// Run the recall in a goroutine; it blocks until we close block.
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = a.OnMutation("sessB", "myvol", "proj/file")
	}()

	// Wait until the recall is in-flight.
	s.Eventually(func() bool { return fr.callCount() == 1 }, time.Second, time.Millisecond)

	// Store must NOT have seen RevokeGen yet (recall RTT still in progress).
	s.Empty(st.revokedGensCopy(), "RevokeGen must not fire before recall completes")

	// Unblock the recall — OnMutation will call RevokeGen then close rs.done.
	close(block)
	<-done

	// After OnMutation returns, RevokeGen must have been called with the
	// correct gen for the correct (identity, volume) key.
	revs := st.revokedGensCopy()
	s.Require().Len(revs, 1, "exactly one RevokeGen call expected")
	s.Equal(revokedGen, revs[0], "revoked gen must match the holder's grant gen")
	s.Equal(watermark.Key{Identity: "userA", Volume: "myvol"}, st.revokedKeys[0],
		"fence key must be {principal, volume} of the recalled holder")
}

// TestHandoffRevokesGenWithCorrectFenceKey verifies that the fence key used in
// RevokeGen matches the watermark.Key that Apply uses ({principal, volume}),
// not the session ID.
func (s *ArbiterSuite) TestHandoffRevokesGenWithCorrectFenceKey() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	const principal = "alice"
	const volume = "data"

	a.Request("sess-alice", "subtree", principal, volume, "")
	s.Require().NoError(a.OnMutation("sess-bob", "data", "subtree/x"))

	s.Require().Len(st.revokedKeys, 1)
	s.Equal(watermark.Key{Identity: principal, Volume: volume}, st.revokedKeys[0],
		"fence key must be {principal, volume}, not {sessionID, root}")
}

// TestHandoffGenZeroNotRevoked verifies that if for some reason an entry has
// gen=0 (untagged, shouldn't happen via Request but defensive), RevokeGen is
// NOT called (gen 0 is the "no delegation gen" sentinel).
func (s *ArbiterSuite) TestHandoffGenZeroNotRevoked() {
	fr := &fakeRecaller{}
	st := newFakeStore()
	a := s.newArbiterWithStore(fr, st)

	// Manually inject a gen-0 entry (simulate a pre-fencing delegation).
	a.mu.Lock()
	a.table.entries = append(a.table.entries, entry{
		owner: "sessA", root: "proj", principal: "userA", volume: "vol", gen: 0,
	})
	a.mu.Unlock()

	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"))

	s.Empty(st.revokedGensCopy(), "gen=0 must never be passed to RevokeGen")
}

// ---------------------------------------------------------------------------
// Durable per-(identity,volume) gen tests
// ---------------------------------------------------------------------------

// TestArbiterUsesDurableGens verifies that the Arbiter calls store.NextGen
// (not an in-memory counter) when stamping grants. A fakeStore that already
// has GenHi advanced (simulating a prior server run) causes the Arbiter to
// stamp grants ABOVE the prior max — i.e., the Arbiter never resets to 1.
func (s *ArbiterSuite) TestArbiterUsesDurableGens() {
	fr := &fakeRecaller{}
	st := newFakeStore()

	// Pre-advance GenHi for userA/vol to 5 (simulating a prior server run).
	k := watermark.Key{Identity: "userA", Volume: "vol"}
	for i := 0; i < 5; i++ {
		_, err := st.NextGen(k)
		s.Require().NoError(err)
	}

	a := s.newArbiterWithStore(fr, st)

	// First grant after "restart" must be gen 6 (> 5), not gen 1.
	g := a.Request("sessA", "dir1", "userA", "vol", "")
	s.Require().NotEmpty(g.GrantedRoot)
	s.Equal(uint64(6), g.Gen, "post-restart gen must continue above prior GenHi (no reset to 1)")

	// Second grant on the same key must be gen 7.
	g2 := a.Request("sessA", "dir2", "userA", "vol", "")
	s.Require().NotEmpty(g2.GrantedRoot)
	s.Equal(uint64(7), g2.Gen, "subsequent grants must be strictly increasing")
}

// TestDormantFenceRevokeErrorFailsClosed: if revoking an unreclaimed dormant
// grant's gen fails, the contender must NOT proceed (fail closed: the handler
// maps the error to EAGAIN) and the grant is kept.
func (s *ArbiterSuite) TestDormantFenceRevokeErrorFailsClosed() {
	fr := &fakeRecaller{}
	st := &erroringRevokeStore{inner: newFakeStore()}
	a := s.newArbiterWithStore(fr, st)

	g := a.Request("sessA", "dir1", "userA", "vol", "epA")
	s.Require().NotEmpty(g.GrantedRoot)
	s.NotPanics(func() { a.ReleaseSession("sessA") })
	s.advance(DefaultReclaimWait + time.Second)
	s.Require().Error(a.OnMutation("sessB", "vol", "dir1/f"))
	g2 := a.Request("sessB", "dir1", "userB", "vol", "")
	s.Empty(g2.GrantedRoot, "the unfenced grant still holds the region")
}

// erroringRevokeStore wraps a fakeStore and returns an error from RevokeGen.
type erroringRevokeStore struct {
	watermark.MemGrants
	inner *fakeStore
}

func (e *erroringRevokeStore) Get(k watermark.Key) (watermark.Record, error) {
	return e.inner.Get(k)
}
func (e *erroringRevokeStore) Advance(k watermark.Key, wm uint64) error {
	return e.inner.Advance(k, wm)
}
func (e *erroringRevokeStore) NextGen(k watermark.Key) (uint64, error) {
	return e.inner.NextGen(k)
}
func (e *erroringRevokeStore) RevokeGen(_ watermark.Key, _ uint64) error {
	return errInfo("injected revoke failure")
}
func (e *erroringRevokeStore) Close() error { return nil }

// failingSaveStore is a fakeStore whose SaveGrants fails while failSave is set.
type failingSaveStore struct {
	*fakeStore
	failSave bool
}

func (f *failingSaveStore) SaveGrants(volume string, grants []watermark.Grant) error {
	if f.failSave {
		return errInfo("injected save failure")
	}
	return f.fakeStore.SaveGrants(volume, grants)
}

// TestAbsorbedGensFencedOnHandoff: a wider grant absorbs the holder's narrower
// one. The holder may still have un-flushed ops tagged with the narrower gen,
// so a handoff must fence BOTH gens — else those ops replay over the contender.
func (s *ArbiterSuite) TestAbsorbedGensFencedOnHandoff() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g1 := a.Request("sessA", "proj/a", "userA", "vol", "epA")
	g2 := a.Request("sessA", "proj", "userA", "vol", "epA")
	s.Require().Equal("proj", g2.GrantedRoot)
	s.Require().NotEqual(g1.Gen, g2.Gen)
	s.ElementsMatch([]uint64{g1.Gen, g2.Gen}, a.HeldGens("userA", "vol", "epA"),
		"the absorbed gen is still held (the hello reply must not report it fenced)")

	before := a.FenceEpoch()
	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/a/x"))
	s.ElementsMatch([]uint64{g1.Gen, g2.Gen}, st.revokedGensCopy())
	s.Equal(before+2, a.FenceEpoch(), "every durable revoke bumps the fence epoch")
}

// TestAbsorbedGensPersistedAndFencedAfterRestart: the absorbed gens survive a
// restart with the grant and are fenced with it.
func (s *ArbiterSuite) TestAbsorbedGensPersistedAndFencedAfterRestart() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g1 := a.Request("sessA", "proj/a", "userA", "vol", "epA")
	g2 := a.Request("sessA", "proj", "userA", "vol", "epA")

	b := s.newArbiterWithStore(&fakeRecaller{}, st) // restart: dormant
	s.ElementsMatch([]uint64{g1.Gen, g2.Gen}, b.HeldGens("userA", "vol", "epA"))
	s.advance(DefaultReclaimWait + time.Second)
	s.Require().NoError(b.OnMutation("sessB", "vol", "proj/a/x"))
	s.ElementsMatch([]uint64{g1.Gen, g2.Gen}, st.revokedGensCopy())
}

// TestRestartDropsRevokedGrant: a grant whose gen was revoked but whose table
// entry was never re-persisted must not be restored — a contender would wait
// reclaim_wait for a holder that can no longer apply anything.
func (s *ArbiterSuite) TestRestartDropsRevokedGrant() {
	st := newFakeStore()
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g := a.Request("sessA", "proj", "userA", "vol", "epA")
	s.Require().NoError(st.RevokeGen(watermark.Key{Identity: "userA", Volume: "vol", Epoch: "epA"}, g.Gen))

	b := s.newArbiterWithStore(&fakeRecaller{}, st)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	s.Require().NoError(b.OnMutationCtx(ctx, "sessB", "vol", "proj/x"), "no dormant wait on a fenced grant")
	persisted, err := st.LoadGrants()
	s.Require().NoError(err)
	s.Empty(persisted, "the stale entry is dropped from the persisted table too")
}

// TestRequestPersistFailureKeepsAbsorbedGrant: a wider grant that cannot be
// persisted is denied, and the narrower grant it would have absorbed is kept
// (releasing only the new root used to drop it and its gen with it).
func (s *ArbiterSuite) TestRequestPersistFailureKeepsAbsorbedGrant() {
	st := &failingSaveStore{fakeStore: newFakeStore()}
	a := s.newArbiterWithStore(&fakeRecaller{}, st)
	g1 := a.Request("sessA", "proj/a", "userA", "vol", "epA")
	s.Require().Equal("proj/a", g1.GrantedRoot)

	st.failSave = true
	g2 := a.Request("sessA", "proj", "userA", "vol", "epA")
	s.Empty(g2.GrantedRoot)
	s.Equal([]uint64{g1.Gen}, a.HeldGens("userA", "vol", "epA"))
	g3 := a.Request("sessB", "proj/a/x", "userB", "vol", "epB")
	s.Empty(g3.GrantedRoot, "the narrower grant still holds its region")
}

// TestCoalescedWaitHonoursCtx: a contender coalesced onto an in-flight recall
// returns when its own RPC context ends, not only when the recall does.
func (s *ArbiterSuite) TestCoalescedWaitHonoursCtx() {
	block := make(chan struct{})
	fr := &fakeRecaller{block: block}
	a := s.newArbiter(fr)
	a.Request("sessA", "proj", "userA", "vol", "epA")

	leaderDone := make(chan error, 1)
	go func() { leaderDone <- a.OnMutation("sessB", "vol", "proj/x") }()
	s.Require().Eventually(func() bool { return fr.callCount() == 1 }, time.Second, time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	s.Require().ErrorIs(a.OnMutationCtx(ctx, "sessC", "vol", "proj/y"), context.DeadlineExceeded)

	close(block)
	s.NoError(<-leaderDone)
}

// TestMetricsFencesRecallFailuresAndDormant: fences are counted by reason,
// failed recalls are counted, and the dormant gauge follows reap → reclaim.
func (s *ArbiterSuite) TestMetricsFencesRecallFailuresAndDormant() {
	fr := &fakeRecaller{failOn: map[string]bool{"sessC": true}}
	fm := &fakeMetrics{}
	s.setClock(time.Unix(1000, 0))
	a := NewArbiter(fr, Config{
		Cooldown: cooldownConfig{Base: time.Second, Max: time.Minute, Cap: 256},
		Metrics:  fm,
	}, s.now, newFakeStore())

	a.Request("sessA", "proj", "userA", "vol", "epA")
	a.ReleaseSession("sessA")
	s.Equal(1, fm.dormant[len(fm.dormant)-1], "a reaped holder's grant is dormant")
	a.Reclaim("sessA2", "userA", "vol", "epA")
	s.Equal(0, fm.dormant[len(fm.dormant)-1], "reclaimed")

	s.Require().NoError(a.OnMutation("sessB", "vol", "proj/x"))
	s.Equal(1, fm.fences[FenceHandoff], "a recall handoff fences the holder")

	a.Request("sessC", "other", "userC", "vol", "epC")
	s.Require().Error(a.OnMutation("sessB", "vol", "other/x"))
	s.Equal(1, fm.recallFailures)

	a.Request("sessD", "d", "userD", "vol", "epD")
	a.ReleaseIdentity("userD", "vol", "epD")
	s.Equal(1, fm.fences[FenceReleased])
}
