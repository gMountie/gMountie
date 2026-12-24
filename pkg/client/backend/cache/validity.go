package cache

import (
	"crypto/rand"
	"encoding/binary"
	"sync/atomic"
)

// validityState describes whether the Subscribe push stream is live. The zero
// value (stateUnverified) is the safe default: a freshly-constructed tracker on
// a freshly-opened cachedBackend starts in revalidation mode until the
// subscribeConsumer receives its first HEARTBEAT.
type validityState int32

const (
	stateUnverified validityState = 0
	stateVerified   validityState = 1
)

// validityTracker is the freshness arbiter. Trust is PER ENTRY, not global:
// every cached attr/dir entry carries the trust epoch it was fetched or
// revalidated in, and an entry is trusted only while that epoch is current.
//
// The epoch advances on every Subscribe state transition — stream lost
// (markGlobalUnverified) AND stream (re)established (markGlobalVerified). A
// transition means events may have been missed (no resume cursor exists), so
// every entry cached before it must be revalidated once (one GetAttrIfChanged)
// before it is trusted again. While no stream is attached nothing is trusted.
// Entries fetched or revalidated within the live
// epoch are trusted with zero RPCs until the next transition; push
// invalidations keep them fresh in the meantime.
//
// Before this design, the first heartbeat marked the WHOLE cache trusted,
// including entries loaded from a previous mount's disk tier and entries cached
// before a stream drop — events emitted while this client was offline were
// never replayed, so those entries were served stale indefinitely.
//
// trustAll is the Subscribe-disabled mode: freshness is TTL-only, every live
// entry is trusted.
type validityTracker struct {
	state    atomic.Int32  // validityState (stream live?) — metrics / tests
	epoch    atomic.Uint64 // current trust epoch; random non-zero per-mount base, so a zero or foreign stamp is never current
	trustAll atomic.Bool
}

// newValidityTracker starts the epoch at a random per-mount base. Epochs are
// persisted with cached entries (so an entry trusted in the live epoch stays
// trusted after a memory-tier eviction + disk reload); the random base makes a
// stamp written by a PREVIOUS mount practically never equal to a live epoch,
// so a previous mount's disk tier is never trusted without revalidation.
func newValidityTracker() *validityTracker {
	v := &validityTracker{}
	var b [8]byte
	_, _ = rand.Read(b[:])
	base := binary.LittleEndian.Uint64(b[:]) &^ (1<<32 - 1) // room for 2^32 transitions
	if base == 0 {
		base = 1 << 32
	}
	v.epoch.Store(base)
	return v
}

func (v *validityTracker) globalState() validityState {
	return validityState(v.state.Load())
}

// currentEpoch returns the live trust epoch. Callers capture it BEFORE the RPC
// whose result they cache, so an entry is only ever stamped with the epoch the
// fetch actually began in — never a newer epoch a concurrent transition
// advanced to mid-flight (that would trust bytes sampled before the
// transition).
func (v *validityTracker) currentEpoch() uint64 {
	return v.epoch.Load()
}

// trusted reports whether an entry stamped with stamp can be served without a
// revalidation RPC.
func (v *validityTracker) trusted(stamp uint64) bool {
	if v.trustAll.Load() {
		return true
	}
	// Without the push stream nothing says that an entry changed, not even one
	// fetched a moment ago.
	return stamp != 0 && stamp == v.epoch.Load() && v.globalState() == stateVerified
}

// markTrustAll switches to TTL-only freshness (Subscribe disabled).
func (v *validityTracker) markTrustAll() {
	v.trustAll.Store(true)
	v.state.Store(int32(stateVerified))
}

// markGlobalVerified records that the push stream is live. It starts a NEW
// epoch: entries from before this point may have missed events while no stream
// was attached, so they each revalidate once before being trusted.
func (v *validityTracker) markGlobalVerified() {
	v.state.Store(int32(stateVerified))
	v.epoch.Add(1)
}

// markGlobalUnverified records that the push stream is down. It starts a new
// epoch so entries trusted under the lost stream revalidate before reuse.
func (v *validityTracker) markGlobalUnverified() {
	v.state.Store(int32(stateUnverified))
	v.epoch.Add(1)
}
