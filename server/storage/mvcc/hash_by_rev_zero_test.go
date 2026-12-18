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

package mvcc

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/lease"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
)

// A compaction at revision 0 (accepted on a never-compacted store) stores a hash with
// Revision 0. HashByRev(0) means the latest revision: it must hash the current keys,
// not return that stored hash.
func TestHashByRevZeroAfterCompactZero(t *testing.T) {
	b, _ := betesting.NewDefaultTmpBackend(t)
	s := NewStore(zaptest.NewLogger(t), b, &lease.FakeLessor{}, StoreConfig{})
	defer func() { s.Close(); b.Close() }()

	done, err := s.Compact(traceutil.TODO(), 0)
	require.NoError(t, err)
	<-done
	s.Put([]byte("a"), []byte("1"), lease.NoLease) // rev 2
	cur := s.Put([]byte("b"), []byte("2"), lease.NoLease) // rev 3

	h0, rev0, err := s.HashStorage().HashByRev(0)
	require.NoError(t, err)
	hCur, revCur, err := s.HashStorage().HashByRev(cur) // no hash stored at cur: computed
	require.NoError(t, err)
	require.Equal(t, cur, rev0)
	require.Equal(t, cur, revCur)
	require.Equal(t, hCur, h0, "HashByRev(0) should hash the latest revision")
}
