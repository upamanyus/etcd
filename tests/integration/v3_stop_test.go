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

package integration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/framework/integration"
)

// stopIn stops the server of m while its gRPC server is up, as a server does
// when its member is removed, and fails the test if that takes longer than d.
func stopIn(tb testing.TB, m *integration.Member, d time.Duration) {
	tb.Helper()
	start := time.Now()
	done := make(chan struct{})
	go func() { m.Server.HardStop(); close(done) }()
	select {
	case <-done:
		tb.Logf("stopped in %v", time.Since(start))
	case <-time.After(d):
		tb.Fatalf("not stopped after %v", d)
	}
}

// TestV3StopWithStalledStreams ensures that clients which do not read their
// streams do not hold up the server's stop.
func TestV3StopWithStalledStreams(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	cli := clus.Client(0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	val := string(make([]byte, 1<<20))
	mc := pb.NewMaintenanceClient(cli.ActiveConnection())
	wc := pb.NewWatchClient(cli.ActiveConnection())
	ws, err := wc.Watch(ctx)
	require.NoError(t, err)
	require.NoError(t, ws.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("big")}}}))
	for i := 0; i < 40; i++ {
		_, err := cli.Put(ctx, "big", val)
		require.NoError(t, err)
	}
	_, err = mc.Snapshot(ctx, &pb.SnapshotRequest{})
	require.NoError(t, err)
	time.Sleep(time.Second)
	stopIn(t, clus.Members[0], 10*time.Second)
}

// TestV3StopDuringPhysicalCompaction ensures that a server which stops during a
// physical compaction does not wait for it, or report it as done.
func TestV3StopDuringPhysicalCompaction(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	m := clus.Members[0]
	m.Stop(t)
	m.ServerConfig.CompactionBatchLimit = 1
	m.ServerConfig.CompactionSleepInterval = 100 * time.Millisecond
	require.NoError(t, m.Restart(t))
	clus.WaitLeader(t)
	cli := clus.Client(0)
	var rev int64
	for i := 0; i < 1000; i++ {
		r, err := cli.Put(context.Background(), "k", "v")
		require.NoError(t, err)
		rev = r.Header.Revision
	}
	errc := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := cli.Compact(ctx, rev, clientv3.WithCompactPhysical())
		errc <- err
	}()
	time.Sleep(500 * time.Millisecond)
	stopIn(t, clus.Members[0], 10*time.Second)
	require.Error(t, <-errc)
}

// TestV3StopWhileServing stops a server while it serves requests of every kind
// that reads the backend: they should fail, not crash the process.
func TestV3StopWhileServing(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	cli := clus.Client(0)
	bg := context.Background()
	for i := 0; i < 500; i++ {
		_, err := cli.Put(bg, fmt.Sprintf("k%04d", i), "v")
		require.NoError(t, err)
	}
	ep := clus.Members[0].GRPCURL
	ops := []func(context.Context){
		func(c context.Context) { cli.Get(c, "k", clientv3.WithPrefix(), clientv3.WithSerializable()) },
		func(c context.Context) { cli.Get(c, "k", clientv3.WithPrefix()) },
		func(c context.Context) { cli.Put(c, "k0001", "w") },
		func(c context.Context) {
			cli.Txn(c).Then(clientv3.OpGet("k", clientv3.WithPrefix(), clientv3.WithSerializable())).Commit()
		},
		func(c context.Context) { cli.Status(c, ep) },
		func(c context.Context) { cli.HashKV(c, ep, 0) },
		func(c context.Context) { cli.Defragment(c, ep) },
		func(c context.Context) {
			if r, err := cli.Snapshot(c); err == nil {
				r.Read(make([]byte, 10))
				r.Close()
			}
		},
		func(c context.Context) {
			for range cli.Watch(c, "k", clientv3.WithPrefix(), clientv3.WithRev(2), clientv3.WithPrevKV()) {
			}
		},
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, op := range ops {
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					c, cancel := context.WithTimeout(bg, 300*time.Millisecond)
					op(c)
					cancel()
				}
			}()
		}
	}
	time.Sleep(time.Second)
	stopIn(t, clus.Members[0], 15*time.Second)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// TestV3SerializableReadsOnRemovedMember removes a member while clients send it
// serializable reads. The removed member stops; the reads in flight should
// fail, not crash the process.
func TestV3SerializableReadsOnRemovedMember(t *testing.T) {
	integration.BeforeTest(t)

	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 3})
	defer clus.Terminate(t)

	ctx := t.Context()
	cli := clus.Client(0)
	for i := 0; i < 2000; i++ {
		_, err := cli.Put(ctx, fmt.Sprintf("k%05d", i), "v")
		require.NoError(t, err)
	}

	target := clus.Members[2]
	tcli, err := integration.NewClient(t, clientv3.Config{Endpoints: []string{target.GRPCURL}})
	require.NoError(t, err)
	defer tcli.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rctx, cancel := context.WithTimeout(context.Background(), time.Second)
				tcli.Get(rctx, "k", clientv3.WithPrefix(), clientv3.WithSerializable())
				cancel()
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)

	// The remove is refused until every member has been connected for a while.
	deadline := time.Now().Add(20 * time.Second)
	for {
		_, err = cli.MemberRemove(ctx, uint64(target.Server.MemberID()))
		if err == nil || !errors.Is(err, rpctypes.ErrUnhealthy) || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	require.NoError(t, err)
	select {
	case <-target.Server.StopNotify():
	case <-time.After(10 * time.Second):
		t.Fatal("the removed member did not stop")
	}
	time.Sleep(2 * time.Second) // the reads go on against the stopped member
	close(stop)
	wg.Wait()

	target.Client.Close()
	target.Terminate(t)
	clus.Members = clus.Members[:2]
}
