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
	errorspkg "errors"
	"sync"
	"testing"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/auth"
	"go.etcd.io/etcd/server/v3/etcdserver/errors"
	"go.etcd.io/etcd/server/v3/lease"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.etcd.io/etcd/server/v3/storage/schema"
)

// newCleanupServer returns a server with a real backend, store and auth store,
// auth enabled with a root user, as far as Cleanup and the readers below need.
func newCleanupServer(t *testing.T) *EtcdServer {
	lg := zaptest.NewLogger(t)
	be, _ := betesting.NewDefaultTmpBackend(t)
	schema.CreateMetaBucket(be.BatchTx())
	kv := mvcc.New(lg, be, &lease.FakeLessor{}, mvcc.StoreConfig{})
	txn := kv.Write(traceutil.TODO())
	txn.Put([]byte("foo"), []byte("bar"), lease.NoLease)
	txn.End()

	tp, err := auth.NewTokenProvider(lg, "simple", func(uint64) <-chan struct{} {
		ch := make(chan struct{}, 1)
		ch <- struct{}{}
		return ch
	}, time.Minute)
	require.NoError(t, err)
	as := auth.NewAuthStore(lg, schema.NewAuthBackend(lg, be), tp, 4)
	_, err = as.UserAdd(&pb.AuthUserAddRequest{Name: "root", Options: &authpb.UserAddOptions{NoPassword: true}})
	require.NoError(t, err)
	_, err = as.RoleAdd(&pb.AuthRoleAddRequest{Name: "root"})
	require.NoError(t, err)
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "root", Role: "root"})
	require.NoError(t, err)
	require.NoError(t, as.AuthEnable())

	return &EtcdServer{
		lgMu:      new(sync.RWMutex),
		lg:        lg,
		be:        be,
		kv:        kv,
		authStore: as,
		stopping:  make(chan struct{}, 1),
	}
}

// TestReadAfterCleanup checks that the readers of the backend that run outside the
// apply loop (gRPC handlers that a stopped server may still be serving, e.g. after
// this member's removal) fail with a stop error once Cleanup closed the backend,
// instead of dereferencing its nil read transaction.
func TestReadAfterCleanup(t *testing.T) {
	s := newCleanupServer(t)
	root := &auth.AuthInfo{Username: "root", Revision: s.authStore.Revision()}
	ctx := context.Background()

	resp, err := s.rangeOpen(ctx, &pb.RangeRequest{Key: []byte("foo")}, true)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.NoError(t, s.authStore.IsRangePermitted(root, []byte("foo"), nil))

	close(s.stopping)
	s.Cleanup()

	assert.NotPanics(t, func() {
		_, err := s.rangeOpen(ctx, &pb.RangeRequest{Key: []byte("foo")}, true)
		assert.ErrorIs(t, err, errors.ErrStopped)
		_, err = s.countOpen(ctx, []byte("foo"), nil, 0)
		assert.ErrorIs(t, err, errors.ErrStopped)
		assert.Nil(t, s.StorageVersion())
		assert.ErrorIs(t, s.Defragment(), errors.ErrStopped)
		assert.ErrorIs(t, NewServerVersionAdapter(s).UpdateStorageVersion(*semver.New(3, 6, 0, "", "")), errors.ErrStopped)
		assert.ErrorIs(t, s.authStore.IsRangePermitted(root, []byte("foo"), nil), auth.ErrAuthStoreClosed)
		assert.ErrorIs(t, s.authStore.IsAdminPermitted(root), auth.ErrAuthStoreClosed)
		_, err = s.authStore.CheckPassword("root", "")
		assert.ErrorIs(t, err, auth.ErrAuthStoreClosed)
	})
}

// TestReadConcurrentWithCleanup runs the readers while Cleanup closes the backend:
// each read either succeeds or fails with a stop error.
func TestReadConcurrentWithCleanup(t *testing.T) {
	s := newCleanupServer(t)
	root := &auth.AuthInfo{Username: "root", Revision: s.authStore.Revision()}
	ctx := context.Background()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("read panicked: %v", r)
				}
			}()
			for range 200 {
				if _, err := s.rangeOpen(ctx, &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z")}, true); err != nil && !errorspkg.Is(err, errors.ErrStopped) {
					t.Errorf("Range: unexpected error %v", err)
				}
				if err := s.authStore.IsRangePermitted(root, []byte("foo"), nil); err != nil && !errorspkg.Is(err, auth.ErrAuthStoreClosed) {
					t.Errorf("IsRangePermitted: unexpected error %v", err)
				}
				s.StorageVersion()
			}
		}()
	}

	time.Sleep(time.Millisecond)
	close(s.stopping)
	s.Cleanup()
	wg.Wait()
}
