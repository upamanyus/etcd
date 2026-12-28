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

package v3rpc

import (
	"io"
	"testing"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/storage/backend"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
)

// TestSnapshotConcurrencyLimit checks that a member refuses a snapshot request
// while it copies maxConcurrentSnapshots snapshots, and accepts one again when
// a copy has ended.
func TestSnapshotConcurrencyLimit(t *testing.T) {
	be, _ := betesting.NewDefaultTmpBackend(t)
	defer betesting.Close(t, be)
	bg := &slowSnapshots{slowBackend: be, started: make(chan struct{}), finish: make(chan struct{})}
	ms := &maintenanceServer{
		lg:        zaptest.NewLogger(t),
		bg:        bg,
		hdr:       header{sg: raftStatus{}},
		snapshots: make(chan struct{}, maxConcurrentSnapshots),
	}

	errc := make(chan error, maxConcurrentSnapshots+1)
	snapshot := func() { errc <- ms.Snapshot(&pb.SnapshotRequest{}, discardStream{}) }
	for i := 0; i < maxConcurrentSnapshots; i++ {
		go snapshot()
		<-bg.started
	}
	require.ErrorIs(t, ms.Snapshot(&pb.SnapshotRequest{}, discardStream{}), rpctypes.ErrTooManyRequests)

	bg.finish <- struct{}{}
	require.NoError(t, <-errc)
	require.Eventually(t, func() bool { return len(ms.snapshots) < maxConcurrentSnapshots }, 10*time.Second, time.Millisecond)
	go snapshot()
	<-bg.started

	close(bg.finish)
	for i := 0; i < maxConcurrentSnapshots; i++ {
		require.NoError(t, <-errc)
	}
}

type slowBackend = backend.Backend

// slowSnapshots is a backend whose snapshots are copied only when the test says so.
type slowSnapshots struct {
	slowBackend
	started, finish chan struct{}
}

func (s *slowSnapshots) Backend() backend.Backend { return s }

func (s *slowSnapshots) SnapshotBackend() (*semver.Version, backend.Snapshot) {
	return nil, s.Snapshot()
}

func (s *slowSnapshots) Snapshot() backend.Snapshot { return &slowSnapshot{s: s} }

type slowSnapshot struct {
	backend.Snapshot
	s *slowSnapshots
}

func (s *slowSnapshot) Size() int64 { return 1 }

func (s *slowSnapshot) WriteTo(w io.Writer) (int64, error) {
	s.s.started <- struct{}{}
	<-s.s.finish
	n, err := w.Write([]byte{0})
	return int64(n), err
}

func (s *slowSnapshot) Close() error { return nil }

type raftStatus struct{}

func (raftStatus) MemberID() types.ID     { return 1 }
func (raftStatus) Leader() types.ID       { return 1 }
func (raftStatus) CommittedIndex() uint64 { return 1 }
func (raftStatus) AppliedIndex() uint64   { return 1 }
func (raftStatus) Term() uint64           { return 1 }

type discardStream struct {
	grpc.ServerStream
}

func (discardStream) Send(*pb.SnapshotResponse) error { return nil }
