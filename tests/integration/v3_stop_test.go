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
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/etcdserver"
	"go.etcd.io/etcd/server/v3/etcdserver/api/etcdhttp"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3rpc"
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

// TestV3StopDuringLeaseKeepAlive stops a server during lease renewals. The
// goroutine that renews a lease outlives its request handler: its permission
// check should fail once the server has closed the backend, not crash the process.
func TestV3StopDuringLeaseKeepAlive(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1, AuthToken: integration.DefaultTokenJWT})
	defer clus.Terminate(t)
	m := clus.Members[0]

	// Hold the renewals before their permission checks, in a log call, until the
	// server has stopped.
	var hold atomic.Bool
	var held atomic.Int64
	m.Stop(t)
	m.Logger = m.Logger.WithOptions(zap.WrapCore(func(c zapcore.Core) zapcore.Core {
		return zapcore.NewTee(c, logHook(func(msg string) {
			if hold.Load() && strings.HasPrefix(msg, "The member is active") {
				held.Add(1)
				<-m.Server.StopNotify()
			}
		}))
	}))
	m.ServerConfig.Logger = m.Logger
	require.NoError(t, m.Restart(t))
	clus.WaitLeader(t)

	ctx := t.Context()
	lease, err := clus.Client(0).Grant(ctx, 3600)
	require.NoError(t, err)
	authSetupRoot(t, integration.ToGRPC(clus.Client(0)).Auth)
	cli, err := integration.NewClient(t, clientv3.Config{Endpoints: clus.Client(0).Endpoints(), Username: "root", Password: "123"})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.KeepAliveOnce(ctx, lease.ID)
	require.NoError(t, err)

	hold.Store(true)
	for i := 0; i < 16; i++ {
		go cli.KeepAliveOnce(ctx, lease.ID)
	}
	require.Eventually(t, func() bool { return held.Load() > 0 }, 10*time.Second, 10*time.Millisecond)
	stopIn(t, m, 10*time.Second)
	time.Sleep(500 * time.Millisecond) // the renewals go on
}

// logHook is a log core that calls itself with each message.
type logHook func(msg string)

func (h logHook) Enabled(zapcore.Level) bool        { return true }
func (h logHook) With([]zapcore.Field) zapcore.Core { return h }
func (h logHook) Check(e zapcore.Entry, c *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return c.AddCore(e, h)
}
func (h logHook) Write(e zapcore.Entry, _ []zapcore.Field) error { h(e.Message); return nil }
func (h logHook) Sync() error                                    { return nil }

// TestV3HTTPOnStoppedServer sends a stopped server the HTTP requests that read
// the backend. They should fail, and the health checks that read nothing should
// not.
func TestV3HTTPOnStoppedServer(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1, AuthToken: integration.DefaultTokenJWT})
	defer clus.Terminate(t)
	m := clus.Members[0]
	auth := integration.ToGRPC(clus.Client(0)).Auth
	authSetupRoot(t, auth)
	r, err := auth.Authenticate(t.Context(), &pb.AuthenticateRequest{Name: "root", Password: "123"})
	require.NoError(t, err)

	mux := http.NewServeMux()
	etcdhttp.HandleHealth(zap.NewNop(), mux, m.Server)
	mux.Handle("/", etcdhttp.NewPeerHandler(zap.NewNop(), m.Server))
	do := func(method, path, body string) int {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", r.Token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w.Code
	}
	tests := []struct {
		method, path, body string
		running, stopped   int
	}{
		{http.MethodGet, "/health", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/health?serializable=true", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/livez", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz/serializable_read", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz/linearizable_read", "", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz/data_corruption", "", http.StatusOK, http.StatusOK},
		{http.MethodGet, "/readyz/non_learner", "", http.StatusOK, http.StatusOK},
		{http.MethodGet, "/version", "", http.StatusOK, http.StatusOK},
		{http.MethodGet, etcdserver.PeerHashKVPath, "{}", http.StatusOK, http.StatusServiceUnavailable},
		{http.MethodPost, "/members/promote/1", "", http.StatusNotFound, http.StatusInternalServerError},
	}
	for _, tt := range tests {
		require.Equal(t, tt.running, do(tt.method, tt.path, tt.body), tt.path)
	}
	stopIn(t, m, 10*time.Second)
	for _, tt := range tests {
		require.NotPanics(t, func() {
			require.Equal(t, tt.stopped, do(tt.method, tt.path, tt.body), tt.path)
		}, tt.path)
	}
}

// TestV3StopDuringHealthCheck ensures that a health check that waits for a
// quorum does not hold up the server's stop.
func TestV3StopDuringHealthCheck(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 3})
	defer clus.Terminate(t)
	m := clus.Members[0]
	mux := http.NewServeMux()
	etcdhttp.HandleHealth(zap.NewNop(), mux, m.Server)
	clus.Members[1].Stop(t)
	clus.Members[2].Stop(t)

	codes := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz/linearizable_read", nil))
		codes <- w.Code
	}()
	time.Sleep(200 * time.Millisecond)
	require.Empty(t, codes, "the health check did not wait")
	stopIn(t, m, 2*time.Second)
	select {
	case code := <-codes:
		require.Equal(t, http.StatusServiceUnavailable, code)
	case <-time.After(5 * time.Second):
		t.Fatal("the health check did not end")
	}
}

// TestV3StopWithStalledPeerRequest ensures that a peer which does not send the
// body of its hash request does not hold up the server's stop.
func TestV3StopWithStalledPeerRequest(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	m := clus.Members[0]
	srv := httptest.NewServer(etcdhttp.NewPeerHandler(zap.NewNop(), m.Server))
	defer srv.Close()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n", etcdserver.PeerHashKVPath)
	require.NoError(t, err)
	time.Sleep(300 * time.Millisecond)
	stopIn(t, m, 10*time.Second)
}

// TestV3StopServingOrder creates gRPC servers for an etcd server that has not
// started, or is stopped: they should be stopped with it.
func TestV3StopServingOrder(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	m := clus.Members[0]
	m.Stop(t)
	// serve serves gs and returns a function that checks that it was stopped.
	serve := func(gs *grpc.Server) (requireStopped func()) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		donec := make(chan struct{})
		go func() {
			gs.Serve(l)
			close(donec)
		}()
		return func() {
			select {
			case <-donec:
			case <-time.After(5 * time.Second):
				t.Error("the gRPC server was not stopped")
				gs.Stop()
			}
		}
	}

	var err error
	m.Server, err = etcdserver.NewServer(m.ServerConfig)
	require.NoError(t, err)
	requireStopped := serve(v3rpc.Server(m.Server, nil, nil))
	m.Server.Start()
	<-m.Server.ReadyNotify()
	stopIn(t, m, 10*time.Second)
	requireStopped()

	serve(v3rpc.Server(m.Server, nil, nil))()
}
