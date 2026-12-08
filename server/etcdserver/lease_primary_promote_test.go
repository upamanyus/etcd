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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.etcd.io/etcd/server/v3/lease"
)

// TestLeasePrimaryTwoClaimsReleaseRenew: a leader whose claim times out after
// its proposal reached the log proposes again (leasePrimaryLoop: its claim is
// not applied yet), and both claims commit, so the member applies two claims of
// its own in a row, with no demotion between them. A renewal of a lease that
// expired under the first claim waits for the lease's revocation or the
// lessor's demotion; the revocation tagged with the first claim is skipped once
// the second is applied, and the second promotion refreshes the lease, which
// another client keeps alive. The waiting renewal must still return (with
// ErrNotPrimary, so that the client retries under the second claim), not hang
// until the lessor stops (etcd-grove#90).
func TestLeasePrimaryTwoClaimsReleaseRenew(t *testing.T) {
	s := newLeasePrimaryTestServer(t, 1)
	_, err := s.lessor.Grant(2, 1)
	require.NoError(t, err)

	apply := func(index uint64) {
		s.consistIndex.SetConsistentApplyingIndex(index, 1)
		s.ApplyLeasePrimary(uint64(s.MemberID()))
	}
	apply(1) // the first claim: Promote with D = 1s, so lease 2 expires 2s later
	require.Equal(t, uint64(1), s.leaseClaimMine.Load())

	// Wait for lease 2 to expire under the first claim (nothing revokes it here:
	// its revocation, tagged with the first claim, is still in flight).
	require.Eventually(t, func() bool { return s.lessor.Expired(2) }, 10*time.Second, 50*time.Millisecond)

	done := make(chan error, 1)
	go func() {
		_, err := s.leaseRenewAsPrimary(context.Background(), 2)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("renewal of an expired lease returned before its revocation or a demotion: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	apply(2) // the second claim, re-proposed after the first timed out
	require.Equal(t, uint64(2), s.leaseClaimMine.Load())

	// Another client keeps lease 2 alive under the second claim, so the revoke
	// loop never finds it expired again.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				s.lessor.Renew(2)
			}
		}
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, lease.ErrNotPrimary)
	case <-time.After(5 * time.Second):
		t.Fatalf("renewal waiting on the first claim's demotec still blocked 5s after the second claim was applied")
	}
}
