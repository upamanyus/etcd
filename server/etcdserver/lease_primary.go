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

// The lessor's primacy is decided by the log. A member that becomes the raft
// leader proposes a LeasePrimary entry naming itself (a claim, identified by
// the entry's log index); every member's lessor is primary exactly while the
// latest applied claim names it: it is promoted when it applies its own claim
// and demoted when it applies another member's (and, as before, when its raft
// loop sees it lose the leadership). The latest applied claim is computed from
// the applied entries alone, so every member computes the same one at each log
// position.
//
// Three rules keep a deposed primary from breaking a lease the client was
// promised (etcd-io/etcd#15247, #22714):
//
//   - A revocation of an expired lease carries the claim under which its lessor
//     found the lease expired, and is applied only if that claim is still the
//     latest at its position in the log: it is applied before any later claim,
//     so before the next primary's promotion and before any renewal that primary
//     acknowledges.
//   - A primary acknowledges a renewal, or answers a found TimeToLive, only
//     within δ (ServerConfig.LeaseLocalAckWindow) of a confirmation of its claim:
//     a reading c of the clock, taken before a linearizable read that then finds
//     the claim still the latest applied one. The next claim commits after c,
//     and the next primary's promotion extends every lease by D
//     (ServerConfig.LeasePromoteExtension) plus its TTL, which covers δ on clocks
//     that drift by up to ρ.
//   - A not-found TimeToLive is answered only after a fresh linearizable read.

import (
	"context"
	errorspkg "errors"
	"time"

	"go.uber.org/zap"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/etcdserver/errors"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// leaseClaim is a lease-primary claim: its number, the count of LeasePrimary
// entries applied up to and including its own (so the first claim is 1), and the
// member it names. The number is a function of the log's requests alone, not of
// raft's indices, which empty entries shift.
type leaseClaim struct {
	number uint64
	member uint64
}

// leaseConfirmation is a confirmation of the claim claim: at was read from
// time.Now() before a linearizable read that then found claim still the latest
// applied claim and still this member's. done is closed when a newer
// confirmation replaces it.
type leaseConfirmation struct {
	claim uint64
	at    time.Time
	done  chan struct{}
}

// ApplyLeasePrimary applies the claim, made by the entry being applied, of the
// lessor's primacy for member (apply.LeasePrimaryApplier). It runs in the apply
// loop, on every member, for the entries above the consistent index. A claim of
// this member's own is committed to the backend before it promotes the lessor,
// so a claim promotes this member at most once, across restarts.
func (s *EtcdServer) ApplyLeasePrimary(member uint64) {
	tx := s.Backend().BatchTx()
	tx.LockInsideApply()
	prev, _, _ := schema.UnsafeReadLeasePrimaryClaim(tx)
	number := prev + 1
	schema.UnsafeUpdateLeasePrimaryClaim(tx, number, member)
	tx.Unlock()
	s.leaseClaimLatest.Store(&leaseClaim{number: number, member: member})
	if member == uint64(s.MemberID()) {
		// Commit the claim, with the consistent index (the backend's pre-commit
		// hook saves it in the same transaction), before promoting under it: a
		// claim applied again after a crash (raft replays the entries above the
		// persisted consistent index) would get the same number and promote
		// again under it, reviving a lease whose revocation, tagged with that
		// number by the revoke loop before the crash, may still apply
		// (etcd-grove#90). Once committed, the entry is at or below the
		// consistent index, and is never applied to the backend again.
		s.Backend().ForceCommit()
		s.leasePromote(number)
	} else {
		s.leaseDemote()
	}
}

// LeaseClaimCurrent reports whether claim is the latest applied claim
// (apply.LeasePrimaryApplier).
func (s *EtcdServer) LeaseClaimCurrent(claim uint64) bool {
	c := s.leaseClaimLatest.Load()
	return c != nil && c.number == claim
}

// loadLeaseClaim sets the latest applied claim from the backend be (at boot,
// and when a snapshot replaces the backend, after applySnapshot demotes the
// lessor and before it recovers from be), and demotes the lessor unless that
// claim is the one that promoted it.
func (s *EtcdServer) loadLeaseClaim(be backend.Backend) {
	number, member, ok := schema.ReadLeasePrimaryClaim(be.ReadTx())
	if ok {
		s.leaseClaimLatest.Store(&leaseClaim{number: number, member: member})
	} else {
		s.leaseClaimLatest.Store(nil)
	}
	if mine := s.leaseClaimMine.Load(); mine != 0 && (!ok || number != mine) {
		s.leaseDemote()
	}
}

// leasePromote promotes the lessor under this member's claim number.
func (s *EtcdServer) leasePromote(number uint64) {
	s.leasePrimaryMu.Lock()
	s.lessor.Promote(s.Cfg.LeasePromoteExtensionOrDefault())
	s.leaseClaimMine.Store(number)
	s.leasePrimaryMu.Unlock()
	s.kickLeasePrimary()
}

// leaseDemote demotes the lessor.
func (s *EtcdServer) leaseDemote() {
	if s.lessor == nil {
		return
	}
	s.leasePrimaryMu.Lock()
	s.leaseClaimMine.Store(0)
	s.lessor.Demote()
	s.leasePrimaryMu.Unlock()
}

// kickLeasePrimary wakes leasePrimaryLoop.
func (s *EtcdServer) kickLeasePrimary() {
	if s.leasePrimaryKickC == nil {
		return
	}
	select {
	case s.leasePrimaryKickC <- struct{}{}:
	default:
	}
}

// leasePrimaryLoop runs every δ/2, and when kicked: a member whose lessor is
// primary confirms its claim; a leader whose lessor is not primary claims the
// primacy.
func (s *EtcdServer) leasePrimaryLoop() {
	t := time.NewTicker(s.Cfg.LeaseLocalAckWindow() / 2)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-s.leasePrimaryKickC:
		case <-s.stopping:
			return
		}
		if mine := s.leaseClaimMine.Load(); mine != 0 {
			s.confirmLeaseClaim(mine)
			continue
		}
		if s.isLeader() {
			s.claimLeasePrimary()
		}
	}
}

// claimLeasePrimary proposes a claim of the lessor's primacy for this member.
func (s *EtcdServer) claimLeasePrimary() {
	ctx, cancel := context.WithTimeout(s.ctx, s.Cfg.ReqTimeout())
	defer cancel()
	_, err := s.raftRequest(ctx, &pb.InternalRaftRequest{
		LeasePrimary: &pb.LeasePrimaryRequest{MemberId: uint64(s.MemberID())},
	})
	if err != nil {
		s.Logger().Warn("failed to claim the lessor's primacy", zap.Error(err))
	}
}

// confirmLeaseClaim confirms the claim claim (leaseConfirmation).
func (s *EtcdServer) confirmLeaseClaim(claim uint64) {
	c, err := s.leaseFreshRead()
	if err != nil || !s.LeaseClaimCurrent(claim) || s.leaseClaimMine.Load() != claim {
		return
	}
	old := s.leaseConf.Swap(&leaseConfirmation{claim: claim, at: c, done: make(chan struct{})})
	if old != nil {
		close(old.done)
	}
}

// leaseFreshRead reads the clock, then makes a linearizable read (whose
// ReadIndex request is sent after the call), and returns the reading. The read
// runs at the server's context s.ctx, never at a caller's: its error is never
// passed on (every caller answers ErrNotPrimary, ErrLeaderChanged or nothing),
// and ReqTimeout and the server's stop bound it. So a client that cancels during
// a renewal's or a TimeToLive's not-found re-check no longer cuts that read
// short (the goroutine waits at most ReqTimeout); the answer is the same.
func (s *EtcdServer) leaseFreshRead() (time.Time, error) {
	c := time.Now()
	cctx, cancel := context.WithTimeout(s.ctx, s.Cfg.ReqTimeout())
	defer cancel()
	return c, s.read.LinearizableReadNotify(cctx)
}

// waitLeaseAckWindow returns nil once, now, a confirmation of the claim claim
// is at most δ old (by the monotonic clock) and claim is still this member's,
// waiting for newer confirmations (up to ReqTimeout, or ctx).
func (s *EtcdServer) waitLeaseAckWindow(ctx context.Context, claim uint64) error {
	delta := s.Cfg.LeaseLocalAckWindow()
	timer := time.NewTimer(s.Cfg.ReqTimeout())
	defer timer.Stop()
	for {
		if s.leaseClaimMine.Load() != claim {
			return lease.ErrNotPrimary
		}
		conf := s.leaseConf.Load()
		if conf == nil {
			return lease.ErrNotPrimary
		}
		if conf.claim == claim && time.Since(conf.at) <= delta {
			return nil
		}
		select {
		case <-conf.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return lease.ErrNotPrimary
		case <-s.stopping:
			return errors.ErrStopped
		}
	}
}

// leaseRenewAsPrimary renews the lease id in this member's lessor, for a
// client of this member or one forwarded by another member (leasehttp), and
// acknowledges the renewal only within δ of a confirmation of the claim under
// which the lessor is primary (waitLeaseAckWindow, checked after the refresh).
// A "not found" is answered only after a fresh linearizable read.
func (s *EtcdServer) leaseRenewAsPrimary(ctx context.Context, id lease.LeaseID) (int64, error) {
	claim := s.leaseClaimMine.Load()
	if claim == 0 {
		return -1, lease.ErrNotPrimary
	}
	ttl, err := s.lessor.Renew(id)
	if errorspkg.Is(err, lease.ErrLeaseNotFound) {
		if _, rerr := s.leaseFreshRead(); rerr != nil {
			return -1, lease.ErrNotPrimary
		}
		ttl, err = s.lessor.Renew(id)
	}
	if err != nil {
		return -1, err
	}
	if err := s.waitLeaseAckWindow(ctx, claim); err != nil {
		return -1, lease.ErrNotPrimary
	}
	return ttl, nil
}

// leaseTTLKeysMaxBytes bounds the keys a time-to-live answer lists (their total length plus 16 bytes
// each): far above what gRPC sends (its default send limit is math.MaxInt32) and far below
// proto.Marshal's allocation limit (2^48 bytes on 64-bit), which leasehttp's answer goes through.
const leaseTTLKeysMaxBytes = 1 << 40

// leaseTTLKeyFits reports whether a key of length l still fits in a time-to-live
// answer whose keys so far count n bytes (their lengths plus 16 bytes each, n at
// most leaseTTLKeysMaxBytes): whether n+l+16 is at most leaseTTLKeysMaxBytes,
// computed without overflow.
func leaseTTLKeyFits(n, l int) bool {
	return l <= leaseTTLKeysMaxBytes-16-n
}

// leaseTimeToLiveAsPrimary answers r from this member's lessor, for a client
// of this member or one forwarded by another member (leasehttp): a found lease
// within δ of a confirmation of the claim under which the lessor is primary
// (checked after the lookup), a not-found one only after a fresh
// linearizable read, and the lookup after it.
func (s *EtcdServer) leaseTimeToLiveAsPrimary(ctx context.Context, r *pb.LeaseTimeToLiveRequest) (*pb.LeaseTimeToLiveResponse, error) {
	if err := s.waitAppliedIndex(); err != nil {
		return nil, err
	}
	claim := s.leaseClaimMine.Load()

	// gofail: var beforeLookupWhenLeaseTimeToLive struct{}

	le := s.lessor.Lookup(lease.LeaseID(r.ID))
	if le == nil {
		if _, err := s.leaseFreshRead(); err != nil {
			return nil, errors.ErrLeaderChanged
		}
		if le = s.lessor.Lookup(lease.LeaseID(r.ID)); le == nil {
			return nil, lease.ErrLeaseNotFound
		}
	}
	// TODO: fill out ResponseHeader
	resp := &pb.LeaseTimeToLiveResponse{Header: &pb.ResponseHeader{}, ID: r.ID, TTL: int64(le.Remaining().Seconds()), GrantedTTL: le.TTL()}
	if r.Keys {
		ks := le.Keys()
		kbs := make([][]byte, len(ks))
		n := 0
		for i := range ks {
			if !leaseTTLKeyFits(n, len(ks[i])) {
				return nil, errors.ErrRequestTooLarge
			}
			n += len(ks[i]) + 16
			kbs[i] = []byte(ks[i])
		}
		resp.Keys = kbs
	}

	// The leasor could be demoted if leader changed during lookup.
	// We should return error to force retry instead of returning
	// incorrect remaining TTL.
	// NOTE: lease.ErrNotPrimary is not retryable error for
	// client. Instead, uses ErrLeaderChanged.
	if le.Demoted() || claim == 0 {
		return nil, errors.ErrLeaderChanged
	}
	if err := s.waitLeaseAckWindow(ctx, claim); err != nil {
		return nil, errors.ErrLeaderChanged
	}
	return resp, nil
}

// leaseRevokeAfterClaimReadTestHook, if set (by tests only), runs in
// revokeExpiredLease after it reads the claim, before it reads the lease.
var leaseRevokeAfterClaimReadTestHook func()

// revokeExpiredLease revokes the lease lid, if it is expired in this member's
// lessor, by a revocation tagged with the claim under which the lessor is
// primary: applied only if that claim is still the latest at its position in
// the log. The claim is read before the lease: a lessor promoted again after
// the read has a later claim, which skips this revocation. The expiry is read
// under the lessor's lock (Expired), where Renew checks it and refreshes: a
// renewal that refreshes after this reading saw the lease expired too, and
// waits for the revocation instead of being acknowledged.
func (s *EtcdServer) revokeExpiredLease(ctx context.Context, lid int64) error {
	claim := s.leaseClaimMine.Load()
	if claim == 0 {
		return lease.ErrNotPrimary
	}
	if leaseRevokeAfterClaimReadTestHook != nil {
		leaseRevokeAfterClaimReadTestHook()
	}
	expired := s.lessor.Expired(lease.LeaseID(lid))
	if !expired {
		// revoked already, or renewed since the lessor found it expired
		return nil
	}
	_, err := s.raftRequest(ctx, &pb.InternalRaftRequest{
		LeaseRevoke:      &pb.LeaseRevokeRequest{ID: lid},
		LeaseRevokeClaim: claim,
	})
	return err
}
