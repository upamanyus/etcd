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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3alarm"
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

// TestLeaseSnapshotRestoreKeepsStalePrimary (etcd-grove#90, lease-fix6): a
// snapshot that carries a later claim must not leave the lessor primary, under
// the superseded claim, over the leases it brings. Member P (1) applied its
// claim 1 after losing the leadership and confirmed it at a; member Q (2)
// then claimed (claim 2), was promoted and granted lease L at g_Q, with expiry
// g_Q+TTL on Q. P, lagging, receives a snapshot holding claim 2 and L. Between
// the lessor's Recover (which leaves it primary and gives L the expiry forever)
// and loadLeaseClaim, a renewal of L forwarded to P is refreshed and
// acknowledged under claim 1 (within δ of a): its holder is promised
// τ0+TTL > g_Q+TTL, when Q revokes L under claim 2.
func TestLeaseSnapshotRestoreKeepsStalePrimary(t *testing.T) {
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

	// Q's state at the snapshot: claim 2 names Q, and L (TTL 1s) granted at g_Q.
	const lid, ttl = 7, 1
	qbe, qpath := newMemberBackend()
	tx := qbe.BatchTx()
	tx.LockOutsideApply()
	schema.UnsafeUpdateLeasePrimaryClaim(tx, 2, 2)
	schema.UnsafeCreateLeaseBucket(tx)
	schema.MustUnsafePutLease(tx, &leasepb.Lease{ID: lid, TTL: ttl})
	tx.Unlock()
	gQ := time.Now()
	qbe.ForceCommit()
	require.NoError(t, qbe.Close())
	db, err := os.ReadFile(qpath)
	require.NoError(t, err)
	const snapIndex = 10
	_, err = ss.SaveDBFrom(bytes.NewReader(db), snapIndex)
	require.NoError(t, err)

	// P: a follower (Q leads) whose lessor is primary under its claim 1.
	be, _ := newMemberBackend()
	cl := membership.NewCluster(lg)
	cl.SetBackend(schema.NewMembershipBackend(lg, be))
	alarmStore, err := v3alarm.NewAlarmStore(lg, schema.NewAlarmBackend(lg, be))
	require.NoError(t, err)
	ci := cindex.NewConsistentIndex(be)
	s := &EtcdServer{
		lgMu:     new(sync.RWMutex),
		lg:       lg,
		memberID: 1,
		Cfg: config.ServerConfig{
			Logger: lg, DataDir: testdir, TickMs: 1,
			ServerFeatureGate: features.NewDefaultServerFeatureGate("test", lg),
		},
		r: *newRaftNode(raftNodeConfig{
			lg: lg, Node: newNodeRecorder(), transport: newNopTransporter(),
			storage: mockstorage.NewStorageRecorder(""),
		}),
		snapshotter:  ss,
		cluster:      cl,
		consistIndex: ci,
		beHooks:      serverstorage.NewBackendHooks(lg, ci),
		alarmStore:   alarmStore,
		be:           be,
		stopping:     make(chan struct{}),
	}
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
	// P confirms claim 1 at a (its linearizable read found it the latest).
	s.leaseConf.Store(&leaseConfirmation{claim: 1, at: time.Now(), done: make(chan struct{})})

	// A stale forwarder's renewal of L reaches P between Recover and
	// loadLeaseClaim.
	var renewTTL int64
	var renewErr error
	var tau0 time.Time
	ran := false
	applySnapshotAfterLeaseRecoverTestHook = func() {
		ran = true
		renewTTL, renewErr = s.leaseRenewAsPrimary(t.Context(), lid)
		tau0 = time.Now()
	}
	defer func() { applySnapshotAfterLeaseRecoverTestHook = nil }()

	notifyc := make(chan struct{})
	close(notifyc)
	s.applySnapshot(&etcdProgress{appliedi: 5}, &toApply{snapshot: snapMeta(snapIndex), notifyc: notifyc})

	require.True(t, ran, "applySnapshot recovered the lessor")
	require.True(t, s.LeaseClaimCurrent(2), "the snapshot's claim 2 is the latest applied claim")
	require.Zero(t, s.leaseClaimMine.Load(), "P is demoted once the snapshot is applied")
	if renewErr == nil {
		promised := tau0.Add(time.Duration(renewTTL) * time.Second)
		revokedAt := gQ.Add(ttl * time.Second)
		t.Fatalf("lease %d renewed and acknowledged by P under its superseded claim 1 during the snapshot restore: "+
			"its holder is promised %v, after Q, primary under claim 2, revokes it at g_Q+TTL (%v, %v earlier)",
			lid, promised.Format(time.StampMicro), revokedAt.Format(time.StampMicro), promised.Sub(revokedAt))
	}
	require.ErrorIs(t, renewErr, lease.ErrNotPrimary)
}
