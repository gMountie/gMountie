package cache

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/suite"
)

type ValidityTrackerSuite struct{ suite.Suite }

func (s *ValidityTrackerSuite) TestDefaultIsUnverified() {
	v := newValidityTracker()
	s.Assert().Equal(stateUnverified, v.globalState())
}

func (s *ValidityTrackerSuite) TestMarkVerifiedTransitions() {
	v := newValidityTracker()
	v.markGlobalVerified()
	s.Assert().Equal(stateVerified, v.globalState())
}

func (s *ValidityTrackerSuite) TestMarkUnverifiedTransitions() {
	v := newValidityTracker()
	v.markGlobalVerified()
	v.markGlobalUnverified()
	s.Assert().Equal(stateUnverified, v.globalState())
}

func (s *ValidityTrackerSuite) TestZeroStampNeverTrusted() {
	v := newValidityTracker()
	s.Assert().False(v.trusted(0), "an unstamped (disk-loaded) entry is never trusted")
	v.markGlobalVerified()
	s.Assert().False(v.trusted(0))
	s.Assert().True(v.trusted(v.currentEpoch()))
}

// TestNothingIsTrustedWithoutStream: an entry fetched while the push stream is
// down can change unnoticed right after.
func (s *ValidityTrackerSuite) TestNothingIsTrustedWithoutStream() {
	v := newValidityTracker()
	s.False(v.trusted(v.currentEpoch()), "before the first heartbeat")
	v.markGlobalVerified()
	s.True(v.trusted(v.currentEpoch()))
	v.markGlobalUnverified()
	s.False(v.trusted(v.currentEpoch()), "after the stream was lost")
}

// TestStreamLiveDoesNotTrustPriorEntries is the regression for the
// first-heartbeat-trusts-everything bug: an entry stamped before the stream
// became live (or before a reconnect) may have missed events, so it must not
// be trusted after markGlobalVerified.
// TestPreviousMountEpochsNeverMatch: epochs are persisted with entries, so a
// new mount must not be able to land on an epoch a previous mount used.
func (s *ValidityTrackerSuite) TestPreviousMountEpochsNeverMatch() {
	prev := newValidityTracker()
	cur := newValidityTracker()
	s.NotEqual(prev.currentEpoch(), cur.currentEpoch())
	s.False(cur.trusted(prev.currentEpoch()))
}

func (s *ValidityTrackerSuite) TestStreamLiveDoesNotTrustPriorEntries() {
	v := newValidityTracker()
	before := v.currentEpoch()
	v.markGlobalVerified()
	s.Assert().False(v.trusted(before), "pre-heartbeat stamp must revalidate once")
	s.Assert().True(v.trusted(v.currentEpoch()))
}

func (s *ValidityTrackerSuite) TestStreamDropInvalidatesStamps() {
	v := newValidityTracker()
	v.markGlobalVerified()
	live := v.currentEpoch()
	v.markGlobalUnverified()
	s.Assert().False(v.trusted(live))
	gap := v.currentEpoch()
	v.markGlobalVerified() // reconnect
	s.Assert().False(v.trusted(gap), "stamps from the disconnect gap revalidate after reconnect")
}

func (s *ValidityTrackerSuite) TestTrustAllTrustsEverything() {
	v := newValidityTracker()
	v.markTrustAll()
	s.Assert().True(v.trusted(0))
	v.markGlobalUnverified()
	s.Assert().True(v.trusted(0), "Subscribe-disabled mode is TTL-only")
}

func (s *ValidityTrackerSuite) TestConcurrentTransitionsRace() {
	v := newValidityTracker()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(3)
		go func() { defer wg.Done(); v.markGlobalVerified() }()
		go func() { defer wg.Done(); v.markGlobalUnverified() }()
		go func() { defer wg.Done(); _ = v.trusted(v.currentEpoch()) }()
	}
	wg.Wait()
}

func TestValidityTrackerSuite(t *testing.T) {
	suite.Run(t, new(ValidityTrackerSuite))
}
