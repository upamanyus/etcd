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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/pkg/v3/idutil"
	"go.etcd.io/etcd/pkg/v3/notify"
	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/etcd/pkg/v3/wait"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3alarm"
	"go.etcd.io/etcd/server/v3/etcdserver/apply"
	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/features"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/mock/mockstorage"
	serverstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/raft/v3/raftpb"
)

// crashTestServer is member id, a follower (member 2 leads), booted over the
// backend at path as a restart boots (replayTestServer), whose backend commits
// only when forced: the periodic commit is stalled for the whole test, so the
// file at path holds exactly what was committed. Its proposals are recorded
// (the returned node recorder) and return at once.
func crashTestServer(t *testing.T, id types.ID, path string) (*EtcdServer, *nodeRecorder) {
	lg := zaptest.NewLogger(t)
	ci := cindex.NewConsistentIndex(nil)
	bcfg := backend.DefaultBackendConfig(lg)
	bcfg.Path = path
	bcfg.BatchInterval = time.Hour
	bcfg.Hooks = serverstorage.NewBackendHooks(lg, ci)
	be := backend.New(bcfg)
	ci.SetBackend(be)
	schema.CreateMetaBucket(be.BatchTx())

	cl := membership.NewCluster(lg)
	cl.SetBackend(schema.NewMembershipBackend(lg, be))
	les := lease.NewLessor(lg, be, cl, lease.LessorConfig{MinLeaseTTL: 1})
	kv := mvcc.NewStore(lg, be, les, mvcc.StoreConfig{})
	alarms, err := v3alarm.NewAlarmStore(lg, schema.NewAlarmBackend(lg, be))
	require.NoError(t, err)
	tp, err := auth.NewTokenProvider(lg, "simple", func(uint64) <-chan struct{} { return nil }, 300*time.Second)
	require.NoError(t, err)
	as := auth.NewAuthStore(lg, schema.NewAuthBackend(lg, be), tp, bcrypt.MinCost)

	n := newNodeRecorder()
	ctx, cancel := context.WithCancel(t.Context())
	s := &EtcdServer{
		lgMu:     new(sync.RWMutex),
		lg:       lg,
		memberID: id,
		Cfg: config.ServerConfig{
			Logger: lg, TickMs: 1, MaxRequestBytes: 1000,
			LeasePromoteExtension: 100 * time.Millisecond,
			ServerFeatureGate:     features.NewDefaultServerFeatureGate("test", lg),
		},
		r: *newRaftNode(raftNodeConfig{
			lg: lg, Node: n, transport: newNopTransporter(),
			storage: mockstorage.NewStorageRecorder(""),
		}),
		w:                 answeredWait{wait.New()},
		reqIDGen:          idutil.NewGenerator(0, time.Time{}),
		be:                be,
		consistIndex:      ci,
		firstCommitInTerm: notify.NewNotifier(),
		lessor:            les,
		authStore:         as,
		cluster:           cl,
		ctx:               ctx,
		cancel:            cancel,
		stopping:          make(chan struct{}),
		done:              make(chan struct{}),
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
	s.setLead(2)
	t.Cleanup(func() {
		cancel()
		les.Stop()
		kv.Close()
		be.Close()
	})
	return s, n
}

// answeredWait is a wait whose registrations are answered at once, as if the
// proposal were applied.
type answeredWait struct{ wait.Wait }

func (answeredWait) Register(uint64) <-chan any {
	ch := make(chan any, 1)
	ch <- &apply.Result{}
	return ch
}

// TestLeaseClaimReplayAfterCrashDoesNotPromoteAgain (etcd-grove#90,
// lease-fix8): a claim whose apply had not reached the backend when the
// member crashed is applied again at the restart (raft replays the entries
// above the persisted consistent index) and gets the same number; it must not
// promote the lessor again under that number once the revoke loop, in the
// boot before the crash, read it and proposed a revocation tagged with it.
//
// Member P (1), a follower (Q, 2, leads), applies a grant of lease L (TTL 1s),
// which the backend commits, then its own claim 1, which promotes it; the
// backend's next commit stalls. L expires on P; revokeExpiredLease reads claim
// 1, finds L expired and proposes its revocation R tagged 1. P crashes: its
// backend file is what was committed. P restarts over it and raft replays the
// two entries. If the replay promotes P again under claim 1, a renewal of L is
// acknowledged under claim 1 (after a fresh confirmation: R is not yet
// committed); R then commits with claim 1 still the latest, and the applier
// deletes L before the expiry the renewal promised.
func TestLeaseClaimReplayAfterCrashDoesNotPromoteAgain(t *testing.T) {
	const lid, ttl = 7, 1
	grant := func() *raftpb.Entry {
		index, term := uint64(1), uint64(2)
		req := &pb.InternalRaftRequest{
			Header:     &pb.RequestHeader{ID: index},
			LeaseGrant: &pb.LeaseGrantRequest{ID: lid, TTL: ttl},
		}
		return &raftpb.Entry{Index: &index, Term: &term, Data: pbutil.MustMarshalMessage(req)}
	}
	es := []*raftpb.Entry{grant(), leasePrimaryEntry(t, 2, 2, 1)}

	// Boot 1.
	dir := t.TempDir()
	path1 := filepath.Join(dir, "boot1.db")
	s1, n1 := crashTestServer(t, 1, path1)
	s1.apply(es[:1], &etcdProgress{}, nil)
	s1.Backend().ForceCommit() // a periodic commit, before the stall
	s1.apply(es[1:], &etcdProgress{}, nil)
	require.Equal(t, uint64(1), s1.leaseClaimMine.Load(), "P is primary under its claim 1")

	// L expires on P; the revoke loop proposes R under claim 1.
	require.Eventually(t, func() bool { return s1.lessor.Expired(lid) }, 5*time.Second, time.Millisecond)
	require.NoError(t, s1.revokeExpiredLease(s1.ctx, lid))
	var revokes []uint64
	for _, a := range n1.Action() {
		if a.Name != "Propose" {
			continue
		}
		var r pb.InternalRaftRequest
		require.NoError(t, proto.Unmarshal(a.Params[0].([]byte), &r))
		if r.LeaseRevoke != nil && r.LeaseRevoke.ID == lid {
			revokes = append(revokes, r.LeaseRevokeClaim)
		}
	}
	require.Equal(t, []uint64{1}, revokes, "R is proposed under claim 1")

	// P crashes: the disk holds what the backend committed.
	db, err := os.ReadFile(path1)
	require.NoError(t, err)
	path2 := filepath.Join(dir, "boot2.db")
	require.NoError(t, os.WriteFile(path2, db, 0o600))

	// Boot 2: raft replays the entries; P confirms its claim, if it is primary
	// (R is not committed yet), and a renewal of L arrives.
	s2, _ := crashTestServer(t, 1, path2)
	s2.apply(es, &etcdProgress{}, nil)
	require.True(t, s2.LeaseClaimCurrent(1), "claim 1 is the latest applied claim")
	if mine := s2.leaseClaimMine.Load(); mine != 0 {
		s2.leaseConf.Store(&leaseConfirmation{claim: mine, at: time.Now(), done: make(chan struct{})})
	}
	renewTTL, renewErr := s2.leaseRenewAsPrimary(s2.ctx, lid)
	if renewErr == nil {
		for _, claim := range revokes {
			if s2.LeaseClaimCurrent(claim) {
				t.Fatalf("lease %d renewed and acknowledged (TTL %ds) under claim %d after a restart that replayed the claim, "+
					"while its revocation, proposed under the same, still latest, claim before the crash, is pending: "+
					"the applier applies it (uber_applier.go's LeaseRevokeClaim check), deleting the lease before the renewal's promised expiry",
					lid, renewTTL, claim)
			}
		}
	}
	require.ErrorIs(t, renewErr, lease.ErrNotPrimary)
}
