// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package etcdserver

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/pkg/v3/notify"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/lease"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/raft/v3/raftpb"
)

// newLeasePrimaryTestServer is a member id that believes itself the leader,
// with a lessor holding one lease (ID 1).
func newLeasePrimaryTestServer(t *testing.T, id types.ID) *EtcdServer {
	lg := zaptest.NewLogger(t)
	be, _ := betesting.NewDefaultTmpBackend(t)
	t.Cleanup(func() { betesting.Close(t, be) })
	schema.CreateMetaBucket(be.BatchTx())
	s := &EtcdServer{
		lgMu:              new(sync.RWMutex),
		lg:                lg,
		memberID:          id,
		be:                be,
		consistIndex:      cindex.NewConsistentIndex(be),
		firstCommitInTerm: notify.NewNotifier(),
	}
	s.lessor = lease.NewLessor(lg, be, nil, lease.LessorConfig{MinLeaseTTL: 1})
	t.Cleanup(s.lessor.Stop)
	_, err := s.lessor.Grant(1, 60)
	require.NoError(t, err)
	s.setLead(uint64(id))
	return s
}

// lessorPrimary reports whether s's lessor acts as the primary.
func lessorPrimary(s *EtcdServer) bool {
	_, err := s.lessor.Renew(1)
	return !errors.Is(err, lease.ErrNotPrimary)
}

// TestLeasePrimaryNoDoublePromotion: two members that both believe they lead
// (one deposed, one elected) apply the same log, including empty entries of
// older terms applied late, which promoted the lessor of any member that
// believed it led before lease-primary claims. A lessor is primary only under
// its own latest claim: never two under one claim, and never one under no
// claim.
func TestLeasePrimaryNoDoublePromotion(t *testing.T) {
	a := newLeasePrimaryTestServer(t, 1)
	b := newLeasePrimaryTestServer(t, 2)
	type entry struct {
		index, term uint64
		claim       uint64 // member named by a LeasePrimary entry, 0 for an empty entry
	}
	log := []entry{
		{1, 1, 0}, // the old leader's empty entry: both believe they lead
		{2, 1, 1}, // claim 1 for member 1
		{3, 2, 0}, // the next leader's empty entry, applied late by both
		{4, 2, 2}, // claim 2 for member 2
		{5, 2, 0},
	}
	for _, e := range log {
		for _, s := range []*EtcdServer{a, b} {
			s.consistIndex.SetConsistentApplyingIndex(e.index, e.term)
			if e.claim == 0 {
				s.applyEntryNormal(&raftpb.Entry{Index: &e.index, Term: &e.term}, membership.ApplyBoth)
			} else {
				s.ApplyLeasePrimary(e.claim)
			}
		}
		owners := map[uint64]int{}
		for _, s := range []*EtcdServer{a, b} {
			mine := s.leaseClaimMine.Load()
			require.Equal(t, mine != 0, lessorPrimary(s), "member %d: primary exactly under a claim", s.MemberID())
			if mine != 0 {
				owners[mine]++
				require.True(t, s.LeaseClaimCurrent(mine), "member %d: primary only under the latest claim", s.MemberID())
				require.Equal(t, uint64(s.MemberID()), s.leaseClaimLatest.Load().member)
			}
		}
		for claim, n := range owners {
			require.Equal(t, 1, n, "claim %d: one primary", claim)
		}
		require.Equal(t, a.leaseClaimLatest.Load(), b.leaseClaimLatest.Load(), "the latest claim is the same on every member")
	}
	require.Equal(t, uint64(0), a.leaseClaimMine.Load())
	require.Equal(t, uint64(2), b.leaseClaimMine.Load())
}

// TestLeaseClaimNumberIgnoresEmptyEntries: a claim is numbered by the
// LeasePrimary entries applied, not by raft's indices, so two members whose
// logs hold the same requests with empty entries at different places agree on
// every claim; the number survives a reload of the backend (a restart) and the
// next claim continues from it.
func TestLeaseClaimNumberIgnoresEmptyEntries(t *testing.T) {
	a := newLeasePrimaryTestServer(t, 1)
	b := newLeasePrimaryTestServer(t, 2)
	type entry struct {
		index, term uint64
		claim       uint64 // member named by a LeasePrimary entry, 0 for an empty entry
	}
	apply := func(s *EtcdServer, log []entry) {
		for _, e := range log {
			s.consistIndex.SetConsistentApplyingIndex(e.index, e.term)
			if e.claim == 0 {
				s.applyEntryNormal(&raftpb.Entry{Index: &e.index, Term: &e.term}, membership.ApplyBoth)
			} else {
				s.ApplyLeasePrimary(e.claim)
			}
		}
	}
	apply(a, []entry{{1, 1, 0}, {2, 1, 1}, {3, 2, 0}, {4, 2, 2}})
	apply(b, []entry{{1, 1, 0}, {2, 2, 0}, {3, 2, 1}, {4, 3, 0}, {5, 3, 2}})
	require.Equal(t, uint64(2), a.leaseClaimLatest.Load().number)
	require.Equal(t, *a.leaseClaimLatest.Load(), *b.leaseClaimLatest.Load())
	require.True(t, a.LeaseClaimCurrent(2))
	require.False(t, a.LeaseClaimCurrent(4), "a raft index is not a claim")
	b.loadLeaseClaim(b.be)
	require.Equal(t, uint64(2), b.leaseClaimLatest.Load().number)
	require.Equal(t, uint64(2), b.leaseClaimMine.Load(), "the reloaded claim is still member 2's")
	apply(b, []entry{{6, 3, 1}})
	require.Equal(t, uint64(3), b.leaseClaimLatest.Load().number)
	require.Equal(t, uint64(0), b.leaseClaimMine.Load())
}
