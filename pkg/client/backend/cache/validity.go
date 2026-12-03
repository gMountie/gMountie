package cache

import (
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
// before it is trusted again. Entries fetched or revalidated within the live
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
	epoch    atomic.Uint64 // current trust epoch; starts at 1 so a zero stamp is never current
	trustAll atomic.Bool
}

func newValidityTracker() *validityTracker {
	v := &validityTracker{}
	v.epoch.Store(1)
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
	return stamp != 0 && stamp == v.epoch.Load()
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
