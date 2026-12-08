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
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/idutil"
	"go.etcd.io/etcd/pkg/v3/wait"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/config"
	apply2 "go.etcd.io/etcd/server/v3/etcdserver/apply"
	"go.etcd.io/etcd/server/v3/features"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// TestLeaseDemoteBetweenRenewSectionsKeepsPromoteExtension (etcd-grove#90,
// lease-fix9): a Demote between Renew's two critical sections must not let the
// renewal refresh the lease. Member 2 (P_old) is primary under claim 1 and
// confirms it at reading a; this member's (P's) claim 2 commits after a and
// promotes P, extending L to s+D+TTL. A revoke goroutine G, spawned before the
// promotion, reads claim 2 and pauses before reading L; a renewal B passes
// Renew's first section and pauses before its second. P loses the leadership:
// leaseDemote makes L forever. B's second section refreshes L to now+TTL,
// dropping the D extension (B itself is not acknowledged). P_old, which has not
// applied claim 2, acknowledges a renewal of L just before a+δ, promising its
// holder X = τ0+TTL. G resumes after now+TTL and before X, finds L expired, and
// proposes its revocation under claim 2, still the latest claim: the applier
// applies it and deletes L before X.
func TestLeaseDemoteBetweenRenewSectionsKeepsPromoteExtension(t *testing.T) {
	s := newLeasePrimaryTestServer(t, 1)
	lg := s.lg
	n := newNodeRecorder()
	ch := make(chan any, 1)
	ch <- &apply2.Result{} // the revocation, if proposed, goes through consensus
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.Cfg = config.ServerConfig{
		Logger: lg, TickMs: 1, MaxRequestBytes: 1000,
		LeasePromoteExtension: 500 * time.Millisecond,
		ServerFeatureGate:     features.NewDefaultServerFeatureGate("test", lg),
	}
	delta := s.Cfg.LeaseLocalAckWindow()
	s.r = *newRaftNode(raftNodeConfig{lg: lg, Node: n, storage: mockstorage.NewStorageRecorder("")})
	s.w = wait.NewWithResponse(ch)
	s.reqIDGen = idutil.NewGenerator(0, time.Time{})
	s.authStore = auth.NewAuthStore(lg, schema.NewAuthBackend(lg, s.be), nil, 0)
	s.ctx, s.cancel = ctx, cancel
	s.stopping = make(chan struct{})
	s.done = make(chan struct{})

	// Claim 1 names P_old (member 2); L is granted under it.
	s.consistIndex.SetConsistentApplyingIndex(2, 1)
	s.ApplyLeasePrimary(2)
	const lid, ttl = 7, 1
	_, err := s.lessor.Grant(lid, ttl)
	require.NoError(t, err)

	// P_old confirms claim 1 at a; claim 2, P's, commits after a and promotes
	// P at s, extending L to s+D+TTL.
	a := time.Now()
	s.consistIndex.SetConsistentApplyingIndex(3, 1)
	s.ApplyLeasePrimary(1)
	require.Equal(t, uint64(2), s.leaseClaimMine.Load())

	claimRead, goOnG := make(chan struct{}), make(chan struct{})
	between, goOnB := make(chan struct{}), make(chan struct{})
	leaseRevokeAfterClaimReadTestHook = func() { close(claimRead); <-goOnG }
	lease.RenewBetweenSectionsTestHook = func() { close(between); <-goOnB }
	defer func() { leaseRevokeAfterClaimReadTestHook, lease.RenewBetweenSectionsTestHook = nil, nil }()

	// G, a revoke goroutine spawned before the promotion (delayed by
	// ensureLeadership or maxPendingRevokes), reads claim 2.
	revoked := make(chan error, 1)
	go func() { revoked <- s.revokeExpiredLease(ctx, lid) }()
	<-claimRead

	// B passes Renew's first section: the lessor is primary and L is live.
	var renewErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, renewErr = s.leaseRenewAsPrimary(ctx, lid) }()
	<-between

	// P loses the leadership (updateLeadership's demote); then B's second
	// section runs.
	s.setLead(2)
	s.leaseDemote()
	close(goOnB)
	wg.Wait()
	require.ErrorIs(t, renewErr, lease.ErrNotPrimary, "B is not acknowledged")

	// P_old, not having applied claim 2, acknowledges a renewal of L just
	// before a+δ: its holder is promised X = τ0+TTL.
	tau0 := a.Add(delta - time.Millisecond)
	require.True(t, time.Now().Before(tau0), "the steps above took longer than δ (%v)", delta)
	x := tau0.Add(ttl * time.Second)

	// G resumes 200ms before X: after B's now+TTL, before X.
	time.Sleep(time.Until(x.Add(-200 * time.Millisecond)))
	close(goOnG)
	require.NoError(t, <-revoked)
	tr := time.Now()

	for _, act := range n.Action() {
		if act.Name != "Propose" {
			continue
		}
		var r pb.InternalRaftRequest
		require.NoError(t, proto.Unmarshal(act.Params[0].([]byte), &r))
		if r.LeaseRevoke != nil && r.LeaseRevoke.ID == lid && s.LeaseClaimCurrent(r.LeaseRevokeClaim) && tr.Before(x) {
			t.Fatalf("lease %d revoked under claim %d, still the latest claim, %v before the expiry X that P_old's renewal under claim 1 promised (acknowledged within δ of its confirmation, which precedes claim 2's commit): a Demote between Renew's two sections let the renewal refresh L from forever to now+TTL, dropping Promote's extension; the applier applies the revocation (uber_applier.go's LeaseRevokeClaim check), deleting L before X",
				lid, r.LeaseRevokeClaim, x.Sub(tr))
		}
	}
}
