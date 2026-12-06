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

package apply

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"golang.org/x/crypto/bcrypt"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3alarm"
	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/lease"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// testLeasePrimary keeps the latest applied claim, the index of the entry
// being applied when a LeasePrimary entry is applied, as the server does.
type testLeasePrimary struct {
	ci     cindex.ConsistentIndexer
	latest uint64
}

func (p *testLeasePrimary) ApplyLeasePrimary(uint64) {
	p.latest, _ = p.ci.ConsistentApplyingIndex()
}

func (p *testLeasePrimary) LeaseClaimCurrent(claim uint64) bool {
	return p.latest != 0 && p.latest == claim
}

// leaseMember is one member's applier, with its own backend and lessor.
type leaseMember struct {
	ua     UberApplier
	ci     cindex.ConsistentIndexer
	lessor lease.Lessor
}

func newLeaseMember(t *testing.T) *leaseMember {
	lg := zaptest.NewLogger(t)
	be, _ := betesting.NewDefaultTmpBackend(t)
	t.Cleanup(func() { betesting.Close(t, be) })

	cluster := membership.NewCluster(lg)
	cluster.SetBackend(schema.NewMembershipBackend(lg, be))
	cluster.AddMember(&membership.Member{ID: memberID}, true)
	lessor := lease.NewLessor(lg, be, cluster, lease.LessorConfig{MinLeaseTTL: 1})
	t.Cleanup(lessor.Stop)
	kv := mvcc.NewStore(lg, be, lessor, mvcc.StoreConfig{})
	alarmStore, err := v3alarm.NewAlarmStore(lg, schema.NewAlarmBackend(lg, be))
	require.NoError(t, err)
	tp, err := auth.NewTokenProvider(lg, "simple", dummyIndexWaiter, 300*time.Second)
	require.NoError(t, err)
	authStore := auth.NewAuthStore(lg, schema.NewAuthBackend(lg, be), tp, bcrypt.DefaultCost)
	ci := cindex.NewConsistentIndex(be)
	ua := NewUberApplier(ApplierOptions{
		Logger:               lg,
		KV:                   kv,
		AlarmStore:           alarmStore,
		AuthStore:            authStore,
		Lessor:               lessor,
		Cluster:              cluster,
		RaftStatus:           &fakeRaftStatusGetter{},
		SnapshotServer:       &fakeSnapshotServer{},
		ConsistentIndex:      ci,
		Backend:              be,
		QuotaBackendBytesCfg: 16 * 1024 * 1024,
		WarningApplyDuration: time.Hour,
		LeasePrimary:         &testLeasePrimary{ci: ci},
	})
	return &leaseMember{ua: ua, ci: ci, lessor: lessor}
}

// TestLeaseRevokeStaleClaimSkipped: a revocation tagged with a claim that a
// later claim superseded is skipped on every member; one tagged with the
// latest claim, and an untagged (client) revocation, are applied.
func TestLeaseRevokeStaleClaimSkipped(t *testing.T) {
	log := []*pb.InternalRaftRequest{
		{LeaseGrant: &pb.LeaseGrantRequest{ID: 1, TTL: 10}},               // 1
		{LeaseGrant: &pb.LeaseGrantRequest{ID: 2, TTL: 10}},               // 2
		{LeaseGrant: &pb.LeaseGrantRequest{ID: 3, TTL: 10}},               // 3
		{LeasePrimary: &pb.LeasePrimaryRequest{MemberId: 1}},              // 4: claim 4
		{LeasePrimary: &pb.LeasePrimaryRequest{MemberId: 2}},              // 5: claim 5
		{LeaseRevoke: &pb.LeaseRevokeRequest{ID: 1}, LeaseRevokeClaim: 4}, // 6: stale
		{LeaseRevoke: &pb.LeaseRevokeRequest{ID: 2}, LeaseRevokeClaim: 5}, // 7: current
		{LeaseRevoke: &pb.LeaseRevokeRequest{ID: 3}},                      // 8: untagged
	}
	for _, m := range []*leaseMember{newLeaseMember(t), newLeaseMember(t), newLeaseMember(t)} {
		var results []*Result
		for i, r := range log {
			m.ci.SetConsistentApplyingIndex(uint64(i+1), 1)
			results = append(results, m.ua.Apply(&InternalRaftRequestWrapper{InternalRaftRequest: r}, membership.ApplyBoth))
		}
		require.ErrorIs(t, results[5].Err, lease.ErrNotPrimary, "a stale-tagged revoke is skipped")
		require.NoError(t, results[6].Err)
		require.NoError(t, results[7].Err)
		require.NotNil(t, m.lessor.Lookup(1), "the lease of the stale-tagged revoke is still there")
		require.Nil(t, m.lessor.Lookup(2))
		require.Nil(t, m.lessor.Lookup(3))
	}
}
