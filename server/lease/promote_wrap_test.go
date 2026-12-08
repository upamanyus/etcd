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

package lease

import (
	"math"
	"os"
	"testing"
	"time"

	"go.uber.org/zap"
)

// maxTTLNanos is MaxLeaseTTL seconds in nanoseconds, 9*10^18: the largest TTL
// Grant accepts, 2.2*10^17ns (7.1 years) below the int64 limit.
const maxTTLNanos = int64(MaxLeaseTTL) * int64(time.Second)

// checkNotWrapped fails if a lease's expiry is not at least extend in the
// future: Promote set it to now + extend (+ a delay) + its TTL, so a smaller
// remaining time means the duration wrapped past the int64 limit.
func checkNotWrapped(t *testing.T, le *lessor, ids []LeaseID, extend time.Duration) {
	t.Helper()
	for _, id := range ids {
		l := le.Lookup(id)
		if rem := l.Remaining(); rem < extend {
			t.Errorf("lease %d: Remaining() = %v after Promote(%v) with TTL %ds, want at least %v (the expiry wrapped)", id, rem, extend, l.ttl, extend)
		}
	}
	if exp := le.wrapTestHasExpired(); exp {
		t.Errorf("a lease is expired right after Promote(%v)", extend)
	}
}

// wrapTestHasExpired reports whether the lessor has a lease whose expiry has passed.
func (le *lessor) wrapTestHasExpired() bool {
	le.mu.RLock()
	defer le.mu.RUnlock()
	for _, l := range le.leaseMap {
		if l.Remaining() <= 0 {
			return true
		}
	}
	return false
}

// TestPromoteRefreshNoWrap: a lease of the largest TTL, promoted with an
// extension of 8 years. extend + TTL*time.Second = 9.25*10^18ns exceeds the
// int64 limit; wrapped, the expiry is 292 years in the past and the lease is
// expired at once.
func TestPromoteRefreshNoWrap(t *testing.T) {
	dir, be := NewTestBackend(t)
	defer os.RemoveAll(dir)
	defer be.Close()
	le := newLessor(zap.NewNop(), be, clusterLatest(), LessorConfig{MinLeaseTTL: minLeaseTTL})
	defer le.Stop()
	if _, err := le.Grant(1, MaxLeaseTTL); err != nil {
		t.Fatal(err)
	}
	extend := 8 * 365 * 24 * time.Hour
	le.Promote(extend)
	checkNotWrapped(t, le, []LeaseID{1}, extend)
}

// TestPromotePileupNoWrap: the pile-up refresh, delay + extend + TTL*time.Second.
// With a revoke rate of 4 (3 expiries per second), six leases of the largest
// TTL expire in one window, so the 4th to 6th are delayed by 4/3 s to 2 s. The
// extension leaves 1s below the int64 limit: the first refresh (extend + TTL)
// does not wrap, the pile-up refresh (with the delay) does.
func TestPromotePileupNoWrap(t *testing.T) {
	dir, be := NewTestBackend(t)
	defer os.RemoveAll(dir)
	defer be.Close()
	le := newLessor(zap.NewNop(), be, clusterLatest(), LessorConfig{MinLeaseTTL: minLeaseTTL, leaseRevokeRate: 4})
	defer le.Stop()
	var ids []LeaseID
	for i := 1; i <= 6; i++ {
		if _, err := le.Grant(LeaseID(i), MaxLeaseTTL); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, LeaseID(i))
	}
	extend := time.Duration(math.MaxInt64-maxTTLNanos) - time.Second
	le.Promote(extend)
	checkNotWrapped(t, le, ids, extend)
}
