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
	"os"
	"testing"
	"time"

	"go.uber.org/zap"
)

// TestLessorRenewKeepsPromoteExtension: a lessor promoted with the extension D
// (`Promote(D)`, the new lease primary, whose extension covers the renewals the
// previous primary acknowledged within its window before the promotion) must not
// lose D on a renewal: a renewal right after the promotion must leave the lease's
// expiry at least where Promote put it. Otherwise the new primary's expiry pass
// can revoke the lease before the expiry the previous primary promised
// (etcd-grove#90, the S5 renewal row).
func TestLessorRenewKeepsPromoteExtension(t *testing.T) {
	lg := zap.NewNop()
	dir, be := NewTestBackend(t)
	defer be.Close()
	defer os.RemoveAll(dir)

	le := newLessor(lg, be, clusterLatest(), LessorConfig{MinLeaseTTL: minLeaseTTL})
	defer le.Stop()

	// The previous primary's term: the lease is granted and lives.
	le.Promote(0)
	l, err := le.Grant(1, 10)
	if err != nil {
		t.Fatalf("failed to grant lease (%v)", err)
	}
	le.Demote()

	// This member becomes the primary with the extension D.
	const extend = 5 * time.Second
	le.Promote(extend)
	l = le.Lookup(l.ID)
	afterPromote := l.Remaining()
	if afterPromote < 14*time.Second {
		t.Fatalf("Promote(%v): remaining %v, want about %v", extend, afterPromote, 15*time.Second)
	}

	// A renewal right after the promotion.
	if _, err := le.Renew(l.ID); err != nil {
		t.Fatalf("failed to renew the lease (%v)", err)
	}
	afterRenew := le.Lookup(l.ID).Remaining()
	t.Logf("remaining after Promote(%v): %v; after Renew: %v", extend, afterPromote, afterRenew)
	if afterRenew < afterPromote-time.Second {
		t.Errorf("Renew lowered the expiry below Promote's: remaining %v after Promote(%v), %v after Renew",
			afterPromote, extend, afterRenew)
	}
}
