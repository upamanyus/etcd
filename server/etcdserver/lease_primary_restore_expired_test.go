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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/idutil"
	"go.etcd.io/etcd/pkg/v3/wait"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3alarm"
	apply2 "go.etcd.io/etcd/server/v3/etcdserver/apply"
	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/features"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/lease/leasepb"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	serverstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/backend"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// TestLeaseSnapshotRestoreRevivesExpiredLease (etcd-grove#90, lease-fix7): a
// snapshot restore under this member's own claim must not revive a lease its
// revoke loop already found expired under that claim. Member P (1), a
// follower (Q, 2, leads), is primary under its claim 1. Lease L expires on P;
// revokeExpiredLease reads claim 1, finds L expired and proposes its
// revocation R tagged 1. P, lagging, receives a snapshot S taken before R's
// index and before any later claim: claim 1 is its latest claim (P's own, so
// loadLeaseClaim does not demote), and L is live in it. Recover gives L the
// expiry forever, so a renewal of L is refreshed and acknowledged under claim
// 1. R then commits with claim 1 still the latest, and the applier deletes L
// before the expiry the renewal promised.
func TestLeaseSnapshotRestoreRevivesExpiredLease(t *testing.T) {
	lg := zaptest.NewLogger(t)
	testdir := t.TempDir()
	snapdir := filepath.Join(testdir, "member", "snap")
	require.NoError(t, os.MkdirAll(snapdir, 0o755))
	ss := snap.New(lg, snapdir)

	// newMemberBackend returns a backend set up as a member's.
	newMemberBackend := func() (backend.Backend, string) {
		be, path := betesting.NewDefaultTmpBackend(t)
		schema.CreateMetaBucket(be.BatchTx())
		membership.NewCluster(lg).SetBackend(schema.NewMembershipBackend(lg, be))
		kv := mvcc.New(lg, be, &lease.FakeLessor{}, mvcc.StoreConfig{})
		kv.Close()
		return be, path
	}

	// The snapshot S, before R's index: claim 1 names P, and L (TTL 1s) is live.
	const lid, ttl = 7, 1
	sbe, spath := newMemberBackend()
	tx := sbe.BatchTx()
	tx.LockOutsideApply()
	schema.UnsafeUpdateLeasePrimaryClaim(tx, 1, 1)
	schema.UnsafeCreateLeaseBucket(tx)
	schema.MustUnsafePutLease(tx, &leasepb.Lease{ID: lid, TTL: ttl})
	tx.Unlock()
	sbe.ForceCommit()
	require.NoError(t, sbe.Close())
	db, err := os.ReadFile(spath)
	require.NoError(t, err)
	const snapIndex = 10
	_, err = ss.SaveDBFrom(bytes.NewReader(db), snapIndex)
	require.NoError(t, err)

	// P: a follower (Q leads) that records its proposals; a proposal returns
	// at once, as if applied.
	be, _ := newMemberBackend()
	cl := membership.NewCluster(lg)
	cl.SetBackend(schema.NewMembershipBackend(lg, be))
	alarmStore, err := v3alarm.NewAlarmStore(lg, schema.NewAlarmBackend(lg, be))
	require.NoError(t, err)
	ci := cindex.NewConsistentIndex(be)
	n := newNodeRecorder()
	ch := make(chan any, 1)
	ch <- &apply2.Result{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &EtcdServer{
		lgMu:     new(sync.RWMutex),
		lg:       lg,
		memberID: 1,
		Cfg: config.ServerConfig{
			Logger: lg, DataDir: testdir, TickMs: 1, MaxRequestBytes: 1000,
			LeasePromoteExtension: 100 * time.Millisecond,
			ServerFeatureGate:     features.NewDefaultServerFeatureGate("test", lg),
		},
		r: *newRaftNode(raftNodeConfig{
			lg: lg, Node: n, transport: newNopTransporter(),
			storage: mockstorage.NewStorageRecorder(""),
		}),
		w:            wait.NewWithResponse(ch),
		reqIDGen:     idutil.NewGenerator(0, time.Time{}),
		snapshotter:  ss,
		cluster:      cl,
		consistIndex: ci,
		beHooks:      serverstorage.NewBackendHooks(lg, ci),
		alarmStore:   alarmStore,
		be:           be,
		ctx:          ctx,
		cancel:       cancel,
		stopping:     make(chan struct{}),
		done:         make(chan struct{}),
	}
	s.authStore = auth.NewAuthStore(lg, schema.NewAuthBackend(lg, be), nil, 0)
	s.lessor = lease.NewLessor(lg, be, cl, lease.LessorConfig{MinLeaseTTL: 1})
	s.kv = mvcc.New(lg, be, s.lessor, mvcc.StoreConfig{})
	t.Cleanup(func() {
		s.lessor.Stop()
		s.kv.Close()
		s.Backend().Close()
	})
	s.setLead(2)
	ci.SetConsistentApplyingIndex(3, 2)
	s.ApplyLeasePrimary(1)
	require.Equal(t, uint64(1), s.leaseClaimMine.Load())

	// L is granted and expires on P; the revoke loop proposes R under claim 1.
	l, err := s.lessor.Grant(lid, ttl)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return l.Remaining() <= 0 }, 3*time.Second, time.Millisecond)
	require.NoError(t, s.revokeExpiredLease(ctx, lid))

	// P applies S.
	notifyc := make(chan struct{})
	close(notifyc)
	s.applySnapshot(&etcdProgress{appliedi: 5}, &toApply{snapshot: snapMeta(snapIndex), notifyc: notifyc})
	require.True(t, s.LeaseClaimCurrent(1), "the snapshot's claim 1 is the latest applied claim")

	// P confirms claim 1 (R is not committed yet), and a renewal of L arrives.
	s.leaseConf.Store(&leaseConfirmation{claim: 1, at: time.Now(), done: make(chan struct{})})
	renewTTL, renewErr := s.leaseRenewAsPrimary(ctx, lid)

	if renewErr == nil {
		for _, a := range n.Action() {
			if a.Name != "Propose" {
				continue
			}
			var r pb.InternalRaftRequest
			require.NoError(t, proto.Unmarshal(a.Params[0].([]byte), &r))
			if r.LeaseRevoke != nil && r.LeaseRevoke.ID == lid && s.LeaseClaimCurrent(r.LeaseRevokeClaim) {
				t.Fatalf("lease %d renewed and acknowledged (TTL %ds) under claim %d after a snapshot restore, "+
					"while its revocation, proposed under the same, still latest, claim before the restore, is pending: "+
					"the applier applies it (uber_applier.go's LeaseRevokeClaim check), deleting the lease before the renewal's promised expiry",
					lid, renewTTL, r.LeaseRevokeClaim)
			}
		}
	}
	require.ErrorIs(t, renewErr, lease.ErrNotPrimary)
}
