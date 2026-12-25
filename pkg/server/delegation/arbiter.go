package delegation

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"go.gmountie.dev/gmountie/pkg/proto"
	"go.gmountie.dev/gmountie/pkg/server/principal"
	"go.gmountie.dev/gmountie/pkg/server/watermark"
	"go.gmountie.dev/gmountie/pkg/utils/log"
)

// Metrics is the arbiter's optional observability sink. Nil = no-op.
// The interface is defined here (not in pkg/server/metrics) so the
// delegation package stays free of a metrics import; the adapter at the
// wiring site satisfies it structurally.
type Metrics interface {
	GrantsActiveSet(n int)  // current count of held delegations
	RecallInc()             // a successful recall RTT
	CooldownTripInc()       // a root entered cooldown
	FenceInc(reason string) // a gen was revoked (its holder fenced), by reason
	RecallFailureInc()      // a recall failed; the contender retries (EAGAIN)
	GrantsDormantSet(n int) // grants whose holder is gone and has not reclaimed
}

// Fence reasons (the reason label of FenceInc).
const (
	FenceHandoff        = "handoff"            // a recall handed the region to a contender
	FenceUnreachable    = "unreachable_holder" // contended holder without a recall stream
	FenceReclaimTimeout = "reclaim_timeout"    // dormant holder did not come back in reclaim_wait
	FenceDormantTTL     = "dormant_ttl"        // uncontended dormant grant aged out
	FenceReleased       = "released"           // the holder released its grants (clean unmount)
	FenceUntagged       = "untagged"           // grant without a WAL identity lost its session
	FenceAbsorbed       = "absorbed_identity"  // absorbed grant of another WAL identity
)

type Config struct {
	Cooldown cooldownConfig
	Metrics  Metrics // nil = no observability
	// GrantGate, when set, is consulted before every grant: returning false
	// denies the request (with a retry hint). The "exclusive" policy uses it
	// to grant only while no other session is active on the volume. nil =
	// always allowed ("subtree" policy).
	GrantGate func(owner, volume string) bool
	// ReclaimWait is how long, after a holder's session went away (reap or
	// server restart), a contender waits for that WAL identity to come back
	// and reclaim its grant before fencing it (revoking its gen) and taking
	// over. 0 = DefaultReclaimWait.
	ReclaimWait time.Duration
	// DormantTTL bounds how long an unreclaimed, uncontended dormant grant is
	// kept before it is fenced and dropped. 0 = DefaultDormantTTL.
	DormantTTL time.Duration
}

// Defaults for Config.ReclaimWait / Config.DormantTTL.
const (
	DefaultReclaimWait = 30 * time.Second
	DefaultDormantTTL  = 7 * 24 * time.Hour
)

// dormantPoll is how often a contender re-checks a dormant grant it waits on.
const dormantPoll = 50 * time.Millisecond

// sweepInterval rate-limits the dormant-TTL sweep: it scans the whole table,
// and OnMutationCtx runs on every RPC while any grant exists.
const sweepInterval = time.Second

// helloGrace: a session that has not yet introduced its WAL identity (the
// Recall-stream hello) gets this long from first being seen before it may
// fence an expired dormant grant of its own principal — it may BE that grant's
// holder, back after the window, whose hello is still on its way (the client
// reopens the Recall stream within 5s). Without it a holder returning late with
// nobody else around fenced itself on its first read.
const helloGrace = 10 * time.Second

// errCoalescedRecallFailed is returned by a coalesced OnMutation waiter when
// the in-flight leader recall failed and the root is still foreign-owned.
// arbitrateContention maps any non-nil error to FS_EAGAIN.
type errCoalescedStr string

func (e errCoalescedStr) Error() string { return string(e) }

const errCoalescedRecallFailed errCoalescedStr = "delegation: coalesced recall failed; root still foreign-owned"

// regionState tracks an in-flight recall so concurrent contenders coalesce
// onto one recall instead of stampeding the holder.
type regionState struct {
	done chan struct{} // closed when the in-flight recall finishes
	// again: the holder could not be asked, so whoever waited has to start over
	// too. Set before done closes.
	again bool
}

// regionKey identifies a delegated root being recalled within its volume —
// the arbitration domain is (volume, root), never root alone.
type regionKey struct {
	volume string
	root   string
}

type Arbiter struct {
	gate        func(owner, volume string) bool // nil = always allowed
	reclaimWait time.Duration
	dormantTTL  time.Duration
	recaller    Recaller
	now         func() time.Time
	metrics     Metrics // nil = no-op
	store       watermark.Store

	mu       sync.Mutex
	table    *delegationTable
	cooldown *cooldownTable
	regions  map[regionKey]*regionState // keyed by (volume, delegated root) being recalled
	// introduced: sessions that named their WAL identity (Reclaim); firstSeen:
	// when a not-yet-introduced session was first arbitrated (helloGrace).
	introduced map[string]bool
	firstSeen  map[string]time.Time
	grantCount atomic.Int64 // maintained at every table mutation (under mu)
	// fenceEpoch is bumped after every durable RevokeGen. An Apply stream
	// caches its identity's revoked gens; when this moves it reloads them, so
	// a gen fenced mid-stream stops the stream at its next op (FenceEpoch).
	fenceEpoch atomic.Uint64
	lastSweep  time.Time // last dormant-TTL sweep (under mu)

	// testHookAfterGrantInsert, when non-nil, runs (under a.mu) between the
	// table insert in Request and the counter re-derivation that follows. It
	// exists solely so the race test can deterministically park Request inside
	// that window and prove the lock-free fast path cannot observe a stale
	// zero against an inserted grant. Always nil in production.
	testHookAfterGrantInsert func()
}

// NewArbiter creates a new Arbiter. store is required and must not be nil;
// it is used to durably record revoked delegation generations on handoff.
//
// The persisted grant table (store.LoadGrants) is loaded as DORMANT entries:
// their sessions did not survive the restart, but their WAL identities may
// still hold un-flushed ops, so a contender waits for a reclaim (or fences
// them) instead of proceeding as if the volume were free.
func NewArbiter(r Recaller, cfg Config, now func() time.Time, store watermark.Store) *Arbiter {
	a := &Arbiter{
		recaller:    r,
		now:         now,
		gate:        cfg.GrantGate,
		metrics:     cfg.Metrics,
		store:       store,
		table:       newDelegationTable(),
		cooldown:    newCooldownTable(cfg.Cooldown),
		regions:     make(map[regionKey]*regionState),
		introduced:  make(map[string]bool),
		firstSeen:   make(map[string]time.Time),
		reclaimWait: cfg.ReclaimWait,
		dormantTTL:  cfg.DormantTTL,
	}
	if a.reclaimWait <= 0 {
		a.reclaimWait = DefaultReclaimWait
	}
	if a.dormantTTL <= 0 {
		a.dormantTTL = DefaultDormantTTL
	}
	grants, err := store.LoadGrants()
	if err != nil {
		log.Log.Error("delegation: cannot load the persisted grant table; holders' un-flushed WAL ops are unprotected until they reconnect",
			zap.Error(err))
	}
	boot := now()
	stale := map[string]bool{} // volumes whose persisted table held a revoked grant
	restored := 0
	for _, g := range grants {
		e := entry{
			root: g.Root, principal: g.Principal, volume: g.Volume, epoch: g.Epoch, gen: g.Gen,
			absorbed: g.Absorbed, dormantSince: boot,
		}
		// A grant whose gen was revoked (fenced) but whose table entry was
		// never re-persisted — the persist after a fence failed, or the server
		// died between the two — must not come back: a contender would wait
		// reclaim_wait for a holder that can no longer apply anything.
		if revoked, err := a.anyRevoked(e); err != nil || revoked {
			if err != nil {
				log.Log.Error("delegation: cannot check a persisted grant against the revoked gens; dropping it",
					zap.String("volume", g.Volume), zap.String("root", g.Root), zap.Error(err))
			}
			stale[g.Volume] = true
			continue
		}
		a.table.entries = append(a.table.entries, e)
		restored++
	}
	for vol := range stale {
		if err := a.persistLocked(vol); err != nil {
			log.Log.Error("delegation: persisting the grant table after dropping fenced grants failed", zap.Error(err))
		}
	}
	if restored > 0 {
		log.Log.Info("delegation: restored grants as dormant (awaiting reclaim)", zap.Int("grants", restored),
			zap.Duration("reclaim_wait", a.reclaimWait))
	}
	a.grantCount.Store(int64(a.table.size()))
	a.mDormant()
	return a
}

// anyRevoked reports whether any of e's gens is in its identity's revoked set.
func (a *Arbiter) anyRevoked(e entry) (bool, error) {
	gens := e.gens()
	if len(gens) == 0 {
		return false, nil
	}
	rec, err := a.store.Get(watermark.Key{Identity: e.principal, Volume: e.volume, Epoch: e.epoch})
	if err != nil {
		return false, err
	}
	for _, g := range gens {
		for _, r := range rec.RevokedGens {
			if g == r {
				return true, nil
			}
		}
	}
	return false, nil
}

// FenceEpoch returns a counter bumped after every durable gen revocation.
// Readers that cache revoked gens re-read them when it changes.
func (a *Arbiter) FenceEpoch() uint64 { return a.fenceEpoch.Load() }

// revokeGens durably revokes every gen of e (its own and the absorbed ones).
// It stops at the first failure (the caller then keeps the entry: fail
// closed); gens revoked before it stay revoked, which is safe.
func (a *Arbiter) revokeGens(e entry, reason string) error {
	key := watermark.Key{Identity: e.principal, Volume: e.volume, Epoch: e.epoch}
	for _, g := range e.gens() {
		if err := a.store.RevokeGen(key, g); err != nil {
			return err
		}
		a.fenceEpoch.Add(1)
		if a.metrics != nil {
			a.metrics.FenceInc(reason)
		}
	}
	return nil
}

// persistLocked durably saves volume's table (caller holds a.mu).
func (a *Arbiter) persistLocked(volume string) error {
	es := a.table.volumeEntries(volume)
	gs := make([]watermark.Grant, 0, len(es))
	for _, e := range es {
		gs = append(gs, watermark.Grant{Volume: e.volume, Root: e.root, Principal: e.principal, Epoch: e.epoch, Gen: e.gen, Absorbed: e.absorbed})
	}
	return a.store.SaveGrants(volume, gs)
}

// fenceLocked revokes e's gen (durable) and drops it from the table and the
// persisted table — the holder's later replay is fenced (ESTALE). Caller holds
// a.mu. Returns the RevokeGen error (the entry is then kept: fail closed).
func (a *Arbiter) fenceLocked(e entry, reason, why string) error {
	if err := a.revokeGens(e, reason); err != nil {
		return err
	}
	a.table.release(e.volume, e.root)
	if err := a.persistLocked(e.volume); err != nil {
		log.Log.Error("delegation: persisting the grant table after a fence failed", zap.Error(err))
	}
	a.grantCount.Store(int64(a.table.size()))
	a.mGrantsActive()
	log.Log.Warn("delegation: grant fenced (gen revoked); its holder's un-flushed WAL ops will be rejected on replay",
		zap.String("why", why), zap.String("volume", e.volume), zap.String("root", e.root),
		zap.String("principal", e.principal), zap.Uint64("gen", e.gen), zap.Uint64s("absorbed_gens", e.absorbed))
	return nil
}

// HeldGens returns the gens of the grants the WAL identity (principal,
// volume, epoch) holds — the hello reply, from which a returning client learns
// which of its grants were fenced while it was away.
func (a *Arbiter) HeldGens(principal, volume, epoch string) []uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []uint64
	for _, e := range a.table.entries {
		if e.volume == volume && e.principal == principal && e.epoch == epoch {
			out = append(out, e.gens()...)
		}
	}
	return out
}

// maxLostGens bounds the hello reply: only a reply that is still on its way can
// bring a dead grant, so the latest ones are enough.
const maxLostGens = 256

// LostGens returns the gens that were revoked for the WAL identity lately. A
// reply that a returning client gets late, or again, may still carry one.
func (a *Arbiter) LostGens(principal, volume, epoch string) []uint64 {
	rec, err := a.store.Get(watermark.Key{Identity: principal, Volume: volume, Epoch: epoch})
	if err != nil {
		log.Log.Error("delegation: cannot read the revoked gens of a returning client", zap.Error(err))
		return nil
	}
	return rec.RevokedGens[max(0, len(rec.RevokedGens)-maxLostGens):]
}

// ReleaseIdentity drops every grant of the WAL identity (principal, volume,
// epoch): its holder is leaving cleanly with nothing left to flush (unmount),
// so nobody should wait reclaim_wait for it. The gens are revoked anyway, so
// a straggling replay of that identity can never land. Returns the number of
// grants released.
func (a *Arbiter) ReleaseIdentity(principal, volume, epoch string) int {
	if epoch == "" {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var mine []entry
	for _, e := range a.table.entries {
		if e.volume == volume && e.principal == principal && e.epoch == epoch {
			mine = append(mine, e)
		}
	}
	n := 0
	for _, e := range mine {
		if err := a.revokeGens(e, FenceReleased); err != nil {
			log.Log.Error("delegation: revoking a released grant's gen failed; keeping it", zap.Error(err))
			continue
		}
		a.table.release(e.volume, e.root)
		n++
	}
	if n > 0 {
		if err := a.persistLocked(volume); err != nil {
			log.Log.Error("delegation: persisting the grant table after a release failed", zap.Error(err))
		}
		a.grantCount.Store(int64(a.table.size()))
		a.mGrantsActive()
		log.Log.Info("delegation: grants released by their holder (clean unmount)",
			zap.String("volume", volume), zap.String("principal", principal), zap.Int("grants", n))
	}
	return n
}

// sweepExpiredLocked fences dormant grants older than the dormant TTL.
func (a *Arbiter) sweepExpiredLocked(now time.Time) {
	if !a.lastSweep.IsZero() && now.Sub(a.lastSweep) < sweepInterval && !now.Before(a.lastSweep) {
		return
	}
	a.lastSweep = now
	for _, e := range a.table.expiredDormant(now, a.dormantTTL) {
		a.table.entries = append(a.table.entries, e) // fenceLocked releases it
		if err := a.fenceLocked(e, FenceDormantTTL, "dormant TTL expired"); err != nil {
			log.Log.Error("delegation: fencing an expired dormant grant failed; keeping it", zap.Error(err))
		}
	}
}

// Reclaim re-binds every grant of the WAL identity (principal, volume, epoch)
// — dormant after a reap or server restart, or still bound to an older
// session of the same client — to session owner. Called when the client
// announces its identity (Recall-stream hello) and by Apply. Returns how many
// grants were reclaimed.
func (a *Arbiter) Reclaim(owner, principal, volume, epoch string) int {
	if epoch == "" {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.introduced[owner] = true
	delete(a.firstSeen, owner)
	n := a.table.rebind(principal, volume, epoch, owner)
	if n > 0 {
		a.mDormant()
		log.Log.Info("delegation: grants reclaimed by their WAL identity",
			zap.String("volume", volume), zap.String("principal", principal), zap.Int("grants", n))
	}
	return n
}

// mGrantsActive emits the current delegation count; nil-guarded.
func (a *Arbiter) mGrantsActive() {
	if a.metrics != nil {
		a.metrics.GrantsActiveSet(a.table.size())
	}
	a.mDormant()
}

// mDormant emits the dormant-grant count; nil-guarded. Caller holds a.mu.
func (a *Arbiter) mDormant() {
	if a.metrics == nil {
		return
	}
	dormant := 0
	for _, e := range a.table.entries {
		if e.dormant() {
			dormant++
		}
	}
	a.metrics.GrantsDormantSet(dormant)
}

// mRecall emits a successful recall; nil-guarded.
func (a *Arbiter) mRecall() {
	if a.metrics != nil {
		a.metrics.RecallInc()
	}
}

// mCooldownTrip emits a cooldown trip; nil-guarded.
func (a *Arbiter) mCooldownTrip() {
	if a.metrics != nil {
		a.metrics.CooldownTripInc()
	}
}

// Request grants owner a delegation rooted at root, carving around foreign
// subtrees and refusing cooling roots. Returns a grant (empty GrantedRoot =
// denied). root=="" (no piggyback) returns an empty grant without touching the
// table.
//
// principal and volume are stored in the entry to construct the fence key
// ({principal,volume}) when this delegation is later revoked on handoff.
// They must match the watermark.Key used by Apply for the same operation
// stream (Apply derives its key as {id.Principal, volume}).
func (a *Arbiter) Request(owner, root, principal, volume, epoch string) *proto.DelegationGrant {
	if root == "" {
		return &proto.DelegationGrant{}
	}
	// "." names the whole volume on the wire (an empty root means "no
	// request"); internally the volume root is "", which contains every path.
	if root == WireVolumeRoot {
		root = ""
	}
	// Reclaim: the requester's WAL identity may already hold a grant covering
	// root (dormant after a restart, or bound to its previous session). It
	// gets that grant back — same gen, so its pending ops stay valid. An
	// untagged request (no wal_epoch) has no identity and never reclaims.
	a.mu.Lock()
	a.sweepExpiredLocked(a.now())
	a.table.rebind(principal, volume, epoch, owner)
	if a.recallingLocked(volume, root) {
		a.mu.Unlock()
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	if e, ok := a.table.entryFor(volume, root); ok && e.owner == owner {
		excluded := a.table.foreignWithin(volume, e.root, owner)
		a.mu.Unlock()
		granted := e.root
		if granted == "" {
			granted = WireVolumeRoot
		}
		return &proto.DelegationGrant{GrantedRoot: granted, ExcludedPaths: excluded, Gen: e.gen}
	}
	a.mu.Unlock()
	if a.gate != nil && !a.gate(owner, volume) {
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	// Allocate a durable per-(identity,volume,epoch) gen BEFORE taking a.mu:
	// NextGen is an fsync, and holding the arbiter lock across it stalled
	// every arbitration (each mutating RPC of every client) behind the disk.
	// A gen allocated for a request that is then denied is simply skipped —
	// gens only need to be unique and increasing, never dense. On NextGen
	// failure we deny (return RetryAfterMs) — never grant with gen=0, which is
	// the "untagged / never fenced" sentinel and would reopen the false-fence
	// hole.
	// A cooling root is denied without allocating (cheap check first: a
	// recall storm must not cost an fsync per denied request); the check is
	// repeated under the lock below, where it is authoritative.
	a.mu.Lock()
	cooling := a.cooldown.cooling(volume, root, a.now())
	a.mu.Unlock()
	if cooling {
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	fenceKey := watermark.Key{Identity: principal, Volume: volume, Epoch: epoch}
	gen, genErr := a.store.NextGen(fenceKey)
	if genErr != nil {
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	a.cooldown.sweep(now)
	if a.cooldown.cooling(volume, root, now) || a.recallingLocked(volume, root) {
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	// Pessimistic floor: publish "a grant may exist" BEFORE the table insert.
	// The fast-path reader is lock-free, so store-after-insert leaves a window
	// where the table holds a grant the counter doesn't reflect — a contender
	// reading the stale zero would skip arbitration (and the ErrNoStream
	// gen-fence) against a live delegation. Over-approximation in the other
	// direction is always safe: a non-zero count merely sends the reader to
	// the slow path, which serializes on a.mu and sees the truth.
	a.grantCount.Add(1)
	before := a.table.snapshot()
	granted, excluded, orphans, ok := a.table.grant(owner, root, principal, volume, epoch, gen)
	if ok && a.testHookAfterGrantInsert != nil {
		a.testHookAfterGrantInsert()
	}
	if !ok {
		// Denial: the gen slot was consumed but no entry was created. Re-derive
		// the true count so the +1 floor above doesn't leak — an un-corrected
		// floor would permanently overcount and (harmlessly, but needlessly)
		// force every future fast-path read to the slow path.
		a.grantCount.Store(int64(a.table.size()))
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	// An absorbed grant of another WAL identity cannot ride along under this
	// one's gen: fence it, or deny (restoring the table) if that fails.
	for _, o := range orphans {
		if err := a.revokeGens(o, FenceAbsorbed); err != nil {
			log.Log.Error("delegation: fencing an absorbed grant of another identity failed; denying the grant", zap.Error(err))
			a.table.entries = before
			a.grantCount.Store(int64(a.table.size()))
			return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
		}
	}
	// Persist before the client can defer anything under this grant: after a
	// restart the table must still say who holds the region. On failure the
	// table is restored as it was — releasing just the new root would also
	// drop the narrower grants it absorbed (and their gens with them).
	if err := a.persistLocked(volume); err != nil {
		log.Log.Error("delegation: persisting the grant table failed; denying the grant", zap.Error(err))
		a.table.entries = before
		a.grantCount.Store(int64(a.table.size()))
		return &proto.DelegationGrant{RetryAfterMs: uint64(a.cfgRetryMs())}
	}
	a.grantCount.Store(int64(a.table.size()))
	a.mGrantsActive()
	if granted == "" {
		granted = WireVolumeRoot
	}
	return &proto.DelegationGrant{GrantedRoot: granted, ExcludedPaths: excluded, Gen: gen}
}

// WireVolumeRoot names the whole volume as a delegation root on the wire
// (DelegationRequest.root / DelegationGrant.granted_root / RecallMsg.root).
const WireVolumeRoot = "."

// recallingLocked reports whether a grant that overlaps root is being recalled:
// giving it (or a wider one) to its holder again now would hand out a grant that
// ends with the recall. Caller holds a.mu.
func (a *Arbiter) recallingLocked(volume, root string) bool {
	for rk := range a.regions {
		if rk.volume == volume && (contains(rk.root, root) || contains(root, rk.root)) {
			return true
		}
	}
	return false
}

func (a *Arbiter) cfgRetryMs() int64 { return a.cooldown.cfg.Base.Milliseconds() }

// OnMutation enforces recall-on-contention. If a FOREIGN delegation covers
// path on volume, recall it (releasing the lock across the RPC), trip its
// cooldown, and drop it. Self-owned coverage is a no-op, as is any coverage
// on a DIFFERENT volume — the arbitration domain is (volume, path). Returns
// the recall error so the caller can fail the contender's op closed (map to
// FS_EAGAIN).
func (a *Arbiter) OnMutation(contender, volume, path string) error {
	return a.OnMutationCtx(context.Background(), contender, volume, path)
}

// OnMutationCtx is OnMutation bounded by ctx (the contender's RPC): a wait on
// a dormant holder ends when ctx does (the client retries the RPC).
//
// A DORMANT covering grant (its session was reaped, or the server restarted)
// is not recalled — nobody would answer. The contender waits until
// dormantSince + reclaim_wait for the holder's WAL identity to come back
// (Reclaim, then the normal recall below applies to it); if it does not,
// the grant is fenced (gen revoked, persist-before-handoff) and the
// contender proceeds. The holder's later replay is rejected with ESTALE —
// loud, never a silent overwrite of the contender's newer data.
func (a *Arbiter) OnMutationCtx(ctx context.Context, contender, volume, path string) error {
	// Hot-path exit: with zero grants anywhere there is nothing to arbitrate.
	// Read handlers call this on every RPC; do not touch a.mu for the common
	// no-delegations case (WAL-off clients, idle volumes).
	if a.grantCount.Load() == 0 {
		return nil
	}
	a.mu.Lock()
	a.sweepExpiredLocked(a.now())
	cov, ok := a.table.entryFor(volume, path)
	if !ok || cov.owner == contender {
		a.mu.Unlock()
		return nil // free, or self-access -> never recall
	}
	if cov.dormant() {
		deadline := cov.dormantSince.Add(a.reclaimWait)
		if a.now().Before(deadline) {
			a.mu.Unlock()
			if err := a.waitDormant(ctx, cov, deadline); err != nil {
				return err
			}
			return a.OnMutationCtx(ctx, contender, volume, path) // re-arbitrate
		}
		// Expired. If the contender could be the holder itself (same
		// principal) and has not introduced its WAL identity yet, give its
		// hello helloGrace to arrive before fencing — else a holder back after
		// the window fences itself on its first read.
		if p, _ := principal.FromContext(ctx); p == cov.principal && !a.introduced[contender] {
			first, seen := a.firstSeen[contender]
			if !seen {
				first = a.now()
				a.firstSeen[contender] = first
			}
			if helloBy := first.Add(helloGrace); a.now().Before(helloBy) {
				a.mu.Unlock()
				if err := a.waitHello(ctx, contender, cov, helloBy); err != nil {
					return err
				}
				return a.OnMutationCtx(ctx, contender, volume, path) // re-arbitrate
			}
		}
		err := a.fenceLocked(cov, FenceReclaimTimeout, "holder did not reclaim within reclaim_wait")
		a.mu.Unlock()
		return err
	}
	owner, root := cov.owner, cov.root
	rk := regionKey{volume: volume, root: root}
	// Coalesce: if this root is already being recalled, wait for that recall.
	if rs := a.regions[rk]; rs != nil {
		done := rs.done
		a.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err() // the contender's RPC is gone; its retry re-arbitrates
		}
		// Re-check: if the leader's recall FAILED the root is still foreign-owned.
		// Return an error so the contender maps it to FS_EAGAIN, consistent with
		// what the leader returns on failure.
		a.mu.Lock()
		cur, stillOwned := a.table.entryFor(volume, path)
		a.mu.Unlock()
		if stillOwned && cur.owner != contender {
			if cur.dormant() {
				// The leader found the holder unreachable and made it
				// dormant: wait for its reclaim (or fence) like the leader.
				return a.OnMutationCtx(ctx, contender, volume, path)
			}
			if rs.again {
				return a.OnMutationCtx(ctx, contender, volume, path)
			}
			return errCoalescedRecallFailed
		}
		return nil
	}
	// Capture the entry's fence key BEFORE releasing the lock. A concurrent
	// ReleaseSession (session reap) could drop the entry during the recall RTT;
	// we must fence the revoked gen even if the entry is gone by then.
	revokedEntry, hasEntry := a.table.entryForRoot(volume, root)

	rs := &regionState{done: make(chan struct{})}
	a.regions[rk] = rs
	a.mu.Unlock()

	// ---- recall RTT happens with NO lock held (barrier = this handoff) ----
	wireRoot := root
	if wireRoot == "" {
		wireRoot = WireVolumeRoot
	}
	err := a.recaller.Recall(owner, wireRoot, revokedEntry.gens()...)

	// A no-stream recall means the holder's recall channel is gone (it
	// disconnected / never opened one). It cannot honour the recall, so we treat
	// contention against it as a CONTENDED HANDOFF: fence the holder's gen —
	// exactly as a delivered recall does on success — so the unreachable holder's
	// un-flushed WAL can never clobber the contender if it resurrects and
	// replays. Skipping the undeliverable RPC is the only difference from a
	// normal handoff. The same goes for a stream that ends before the holder
	// answered. Any OTHER recall error (timeout, holder aborted) stays
	// fail-closed: no release, no revoke, the contender backs off (EAGAIN).
	//
	// This is the corruption-safe replacement for releasing the entry on
	// recall-stream close without revoking: there, a crashed holder could
	// resurrect within grace and replay its un-revoked gen over the contender.
	// Here the gen is fenced at the moment of handoff, before the contender
	// proceeds. A no-CONTENTION blip never reaches here, so it never revokes (no
	// spurious loss); only an actual contended handoff fences the holder.
	// Unreachable holder (no Recall stream) with a WAL identity: its session
	// may be alive — e.g. still flushing during an unmount, or reconnecting
	// after a network blip — so fencing it now discarded writes it was about
	// to deliver (found dogfooding). Make it dormant from now and re-arbitrate:
	// the contender waits reclaim_wait for it to flush and release, or to
	// reopen its stream (hello → reclaim → normal recall), and fences only if
	// it does neither. An untagged holder cannot reclaim: fence at once.
	if errors.Is(err, ErrNoStream) && hasEntry && revokedEntry.epoch != "" {
		a.mu.Lock()
		// Unless it came back just now: it was told that it still has the grant.
		if cur, ok := a.table.entryForRoot(volume, root); ok && cur.claims == revokedEntry.claims {
			a.table.markDormant(volume, root, revokedEntry.gen, a.now())
			a.mDormant()
		}
		delete(a.regions, rk)
		rs.again = true
		close(rs.done)
		a.mu.Unlock()
		log.Log.Info("delegation: holder unreachable on contention; waiting reclaim_wait for it before fencing",
			zap.String("volume", volume), zap.String("root", root), zap.Duration("reclaim_wait", a.reclaimWait))
		return a.OnMutationCtx(ctx, contender, volume, path)
	}
	unreachable := errors.Is(err, ErrNoStream)
	handoff := err == nil || unreachable
	if errors.Is(err, ErrNoStream) {
		log.Log.Warn("delegation: holder unreachable on contention; fencing its gen and handing off (its un-flushed WAL is discarded on replay)",
			zap.String("owner", owner),
			zap.String("volume", volume),
			zap.String("root", root),
			zap.String("contender", contender),
		)
		err = nil // a successful contended handoff: the contender proceeds
	}

	if handoff && hasEntry {
		// Persist-before-handoff: durably record the revoked gens BEFORE
		// releasing the table + closing rs.done, so coalesced waiters (the
		// contenders now unblocked) can never proceed before the fence is
		// durable. If RevokeGen fails, fail the handoff closed: keep the entry,
		// return the error.
		reason := FenceHandoff
		if unreachable {
			reason = FenceUnreachable
		}
		if rErr := a.revokeGens(revokedEntry, reason); rErr != nil {
			err = rErr
			handoff = false
		}
	}

	a.mu.Lock()
	if !handoff && err != nil && a.metrics != nil {
		a.metrics.RecallFailureInc()
	}
	if handoff {
		a.table.release(volume, root)
		if pErr := a.persistLocked(volume); pErr != nil {
			log.Log.Error("delegation: persisting the grant table after a handoff failed", zap.Error(pErr))
		}
		// Store-after-release is safe here (unlike Request's insert): between
		// the release and this store the counter is transiently HIGH (an
		// extra count for an already-freed root), never low — a fast-path
		// reader can only be sent to the slow path needlessly, never skip
		// arbitration against a live grant.
		a.grantCount.Store(int64(a.table.size()))
		a.cooldown.trip(volume, root, a.now())
		a.mRecall()
		a.mCooldownTrip()
		a.mGrantsActive()
	}
	delete(a.regions, rk)
	close(rs.done)
	a.mu.Unlock()
	return err
}

// ReleaseSession DETACHES the delegations of a reaped session: they become
// dormant, keeping their roots and gens. The session is gone, but its WAL
// identity may still hold un-flushed ops (the client was cut off, or crashed
// and will replay on its next mount) — revoking here discarded those ops even
// when nobody else ever wanted the region. A contender now waits for a
// reclaim and fences only then (OnMutationCtx); an uncontended dormant grant
// is fenced after the dormant TTL.
//
// An untagged grant (no wal_epoch: no WAL identity) can never be reclaimed,
// so it is fenced at once instead of making contenders wait for nobody.
func (a *Arbiter) ReleaseSession(sessionID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.introduced, sessionID)
	delete(a.firstSeen, sessionID)
	detached := a.table.detachOwner(sessionID, a.now())
	defer a.mDormant()
	dormant := 0
	for _, e := range detached {
		if e.epoch != "" {
			dormant++
			continue
		}
		if err := a.fenceLocked(e, FenceUntagged, "untagged holder's session gone (no WAL identity to reclaim)"); err != nil {
			log.Log.Error("delegation: fencing an untagged grant failed; keeping it dormant", zap.Error(err))
		}
	}
	if dormant > 0 {
		log.Log.Info("delegation: session gone; its grants are dormant until reclaimed",
			zap.Int("grants", dormant), zap.Duration("reclaim_wait", a.reclaimWait))
	}
}

// waitDormant blocks until the dormant grant cov changes — reclaimed by its
// WAL identity, fenced or released by someone else — or deadline passes, or
// ctx ends (returned as the error: the contender's RPC is gone; its retry
// re-enters and waits for the remainder).
func (a *Arbiter) waitDormant(ctx context.Context, cov entry, deadline time.Time) error {
	t := time.NewTicker(dormantPoll)
	defer t.Stop()
	for {
		a.mu.Lock()
		cur, ok := a.table.entryForRoot(cov.volume, cov.root)
		changed := !ok || !cur.dormant() || cur.gen != cov.gen
		a.mu.Unlock()
		if changed || !a.now().Before(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// waitHello blocks until session contender introduces its WAL identity, the
// dormant grant cov changes, deadline passes, or ctx ends (returned).
func (a *Arbiter) waitHello(ctx context.Context, contender string, cov entry, deadline time.Time) error {
	t := time.NewTicker(dormantPoll)
	defer t.Stop()
	for {
		a.mu.Lock()
		cur, ok := a.table.entryForRoot(cov.volume, cov.root)
		done := a.introduced[contender] || !ok || !cur.dormant() || cur.gen != cov.gen
		a.mu.Unlock()
		if done || !a.now().Before(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
