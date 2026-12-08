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

// TestLeaseRevokeExpiredRacesRenew (etcd-grove#90, lease-fix5): the revoke
// goroutine's expiry check must be ordered with a renewal's, under the lessor's
// lock. A goroutine spawned under claim 1 for an expired lease L is delayed
// (ensureLeadership, maxPendingRevokes) until this member's claim 2 has
// promoted the lessor again and L's new expiry is near. It reads claim 2 and
// looks L up (paused there); a renewal passes Renew's locked expiry check just
// before the expiry (paused there, before its refresh); the goroutine then
// reads L's remaining time, now at most 0, and proposes the revocation under
// claim 2, which is still the latest claim, so it is applied; the renewal is
// then acknowledged under claim 2. L is deleted before the expiry the renewal
// promised.
func TestLeaseRevokeExpiredRacesRenew(t *testing.T) {
	s := newLeasePrimaryTestServer(t, 1)
	lg := s.lg
	n := newNodeRecorder()
	ch := make(chan any, 1)
	ch <- &apply2.Result{} // the revocation, if proposed, goes through consensus
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.Cfg = config.ServerConfig{
		Logger: lg, TickMs: 1, MaxRequestBytes: 1000,
		LeasePromoteExtension: 100 * time.Millisecond,
		ServerFeatureGate:     features.NewDefaultServerFeatureGate("test", lg),
	}
	s.r = *newRaftNode(raftNodeConfig{lg: lg, Node: n, storage: mockstorage.NewStorageRecorder("")})
	s.w = wait.NewWithResponse(ch)
	s.reqIDGen = idutil.NewGenerator(0, time.Time{})
	s.authStore = auth.NewAuthStore(lg, schema.NewAuthBackend(lg, s.be), nil, 0)
	s.ctx, s.cancel = ctx, cancel
	s.stopping = make(chan struct{})
	s.done = make(chan struct{})

	// Claim 1 (the reviewer's c2): L is granted and expires; the revoke loop
	// finds it expired and spawns the goroutine, which is delayed.
	s.consistIndex.SetConsistentApplyingIndex(2, 1)
	s.ApplyLeasePrimary(1)
	const lid = 2
	l, err := s.lessor.Grant(lid, 1)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return l.Remaining() <= 0 }, 3*time.Second, time.Millisecond)

	// Claim 2 (c3), this member's again: Promote refreshes L.
	s.consistIndex.SetConsistentApplyingIndex(3, 1)
	s.ApplyLeasePrimary(1)
	require.Equal(t, uint64(2), s.leaseClaimMine.Load())
	require.Positive(t, l.Remaining())

	looked, goOn := make(chan struct{}), make(chan struct{})
	checked, refresh := make(chan struct{}), make(chan struct{})
	leaseRevokeAfterLookupTestHook = func() { close(looked); <-goOn }
	lease.RenewAfterExpiryCheckTestHook = func() { close(checked); <-refresh }
	defer func() { leaseRevokeAfterLookupTestHook, lease.RenewAfterExpiryCheckTestHook = nil, nil }()

	// The delayed goroutine runs once L's new expiry is near.
	require.Eventually(t, func() bool { return l.Remaining() < 200*time.Millisecond }, 3*time.Second, time.Millisecond)
	revoked := make(chan error, 1)
	go func() { revoked <- s.revokeExpiredLease(ctx, lid) }()
	<-looked

	// A renewal passes Renew's locked expiry check (L not yet expired).
	var ttl int64
	var renewErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); ttl, renewErr = s.leaseRenewAsPrimary(ctx, lid) }()
	<-checked

	// L's expiry passes; the goroutine reads its remaining time.
	require.Eventually(t, func() bool { return l.Remaining() <= 0 }, 3*time.Second, time.Millisecond)
	close(goOn)
	require.NoError(t, <-revoked)
	// The renewal refreshes L and is acknowledged within δ of a confirmation
	// of claim 2.
	s.leaseConf.Store(&leaseConfirmation{claim: 2, at: time.Now(), done: make(chan struct{})})
	close(refresh)
	wg.Wait()

	require.NoError(t, renewErr, "the renewal is acknowledged")
	require.Equal(t, int64(1), ttl)
	for _, a := range n.Action() {
		if a.Name != "Propose" {
			continue
		}
		var r pb.InternalRaftRequest
		require.NoError(t, proto.Unmarshal(a.Params[0].([]byte), &r))
		if r.LeaseRevoke != nil && r.LeaseRevoke.ID == lid && s.LeaseClaimCurrent(r.LeaseRevokeClaim) {
			t.Fatalf("lease %d renewed (TTL %ds) under claim %d, and its revocation proposed under the same, still latest, claim: the applier applies it (uber_applier.go's LeaseRevokeClaim check), deleting the lease before the renewal's promised expiry",
				lid, ttl, r.LeaseRevokeClaim)
		}
	}
}
