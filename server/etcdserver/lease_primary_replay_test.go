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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"golang.org/x/crypto/bcrypt"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/pkg/v3/notify"
	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/etcd/pkg/v3/wait"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3alarm"
	"go.etcd.io/etcd/server/v3/etcdserver/apply"
	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/lease"
	serverstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/backend"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/raft/v3/raftpb"
)

// replayTestServer is member id over the backend at path (created if absent),
// booted as a restart boots: the consistent index and the latest claim are
// read from the backend, which persists the consistent index on every commit,
// and entries go through the server's apply path (EtcdServer.apply) with the
// real applier chain.
func replayTestServer(t *testing.T, id types.ID, path string) (*EtcdServer, backend.Backend) {
	lg := zaptest.NewLogger(t)
	ci := cindex.NewConsistentIndex(nil)
	bcfg := backend.DefaultBackendConfig(lg)
	bcfg.Path = path
	bcfg.Hooks = serverstorage.NewBackendHooks(lg, ci)
	be := backend.New(bcfg)
	ci.SetBackend(be)
	schema.CreateMetaBucket(be.BatchTx())

	cl := membership.NewCluster(lg)
	cl.SetBackend(schema.NewMembershipBackend(lg, be))
	les := lease.NewLessor(lg, be, cl, lease.LessorConfig{MinLeaseTTL: 1})
	t.Cleanup(les.Stop)
	kv := mvcc.NewStore(lg, be, les, mvcc.StoreConfig{})
	t.Cleanup(func() { kv.Close() })
	alarms, err := v3alarm.NewAlarmStore(lg, schema.NewAlarmBackend(lg, be))
	require.NoError(t, err)
	tp, err := auth.NewTokenProvider(lg, "simple", func(uint64) <-chan struct{} { return nil }, 300*time.Second)
	require.NoError(t, err)
	as := auth.NewAuthStore(lg, schema.NewAuthBackend(lg, be), tp, bcrypt.MinCost)

	s := &EtcdServer{
		lgMu:              new(sync.RWMutex),
		lg:                lg,
		memberID:          id,
		be:                be,
		consistIndex:      ci,
		firstCommitInTerm: notify.NewNotifier(),
		lessor:            les,
		cluster:           cl,
		w:                 wait.New(),
	}
	be.SetTxPostLockInsideApplyHook(s.getTxPostLockInsideApplyHook())
	s.uberApply = apply.NewUberApplier(apply.ApplierOptions{
		Logger:               lg,
		KV:                   kv,
		AlarmStore:           alarms,
		AuthStore:            as,
		Lessor:               les,
		Cluster:              cl,
		RaftStatus:           s,
		SnapshotServer:       s,
		ConsistentIndex:      ci,
		Backend:              be,
		QuotaBackendBytesCfg: 16 * 1024 * 1024,
		WarningApplyDuration: time.Hour,
		LeasePrimary:         s,
	})
	s.loadLeaseClaim(be)
	return s, be
}

func leasePrimaryEntry(t *testing.T, index, term, member uint64) *raftpb.Entry {
	req := &pb.InternalRaftRequest{
		Header:       &pb.RequestHeader{ID: index},
		LeasePrimary: &pb.LeasePrimaryRequest{MemberId: member},
	}
	return &raftpb.Entry{Index: &index, Term: &term, Data: pbutil.MustMarshalMessage(req)}
}

// TestLeaseClaimReplayIdempotent: a LeasePrimary entry raft delivers again
// (the same index and term: raft replays the entries above the snapshot at a
// restart) is not numbered again, neither on the running member nor after a
// restart over the persisted backend: the apply path applies it to the backend
// only above the consistent index, which is committed in the same backend
// transaction as the claim.
func TestLeaseClaimReplayIdempotent(t *testing.T) {
	path := t.TempDir() + "/database"
	s, be := replayTestServer(t, 1, path)
	es := []*raftpb.Entry{leasePrimaryEntry(t, 1, 1, 1), leasePrimaryEntry(t, 2, 1, 2)}
	s.apply(es, &etcdProgress{}, nil)
	require.Equal(t, uint64(2), s.leaseClaimLatest.Load().number)

	// the same entries again on the running member
	s.apply(es, &etcdProgress{}, nil)
	require.Equal(t, uint64(2), s.leaseClaimLatest.Load().number, "a replayed claim is not numbered again")
	require.True(t, s.LeaseClaimCurrent(2))
	require.Equal(t, uint64(2), s.consistIndex.ConsistentIndex())

	// a restart: the backend committed and reopened, raft replays from index 1
	be.ForceCommit()
	require.NoError(t, be.Close())
	s, be = replayTestServer(t, 1, path)
	t.Cleanup(func() { betesting.Close(t, be) })
	require.Equal(t, uint64(2), s.consistIndex.ConsistentIndex())
	require.Equal(t, uint64(2), s.leaseClaimLatest.Load().number, "the claim is reloaded with the backend")
	s.apply(es, &etcdProgress{}, nil)
	require.Equal(t, uint64(2), s.leaseClaimLatest.Load().number, "a claim replayed after a restart is not numbered again")
	require.Equal(t, uint64(2), s.leaseClaimLatest.Load().member)

	// the next claim continues the numbering
	s.apply([]*raftpb.Entry{leasePrimaryEntry(t, 3, 2, 1)}, &etcdProgress{}, nil)
	require.Equal(t, uint64(3), s.leaseClaimLatest.Load().number)
	require.Equal(t, uint64(3), s.leaseClaimMine.Load())
}
