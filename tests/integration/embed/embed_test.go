// Copyright 2016 The etcd Authors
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

//go:build !cluster_proxy

// Keep the test in a separate package from other tests such that
// .setupLogging method does not race with other (previously running) servers (grpclog is global).

package embed_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/testutil"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/tests/v3/framework/integration"
	"go.etcd.io/etcd/tests/v3/framework/testutils"
)

var testTLSInfo = transport.TLSInfo{
	KeyFile:        testutils.MustAbsPath("../../fixtures/server.key.insecure"),
	CertFile:       testutils.MustAbsPath("../../fixtures/server.crt"),
	TrustedCAFile:  testutils.MustAbsPath("../../fixtures/ca.crt"),
	ClientCertAuth: true,
}

func TestEmbedEtcd(t *testing.T) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	tests := []struct {
		cfg embed.Config

		werr     string
		wpeers   int
		wclients int
	}{
		{werr: "advertise-client-urls is required"},
		{werr: "should be at least"},
		{werr: "is too long"},
		{wpeers: 1, wclients: 1},
		{wpeers: 2, wclients: 1},
		{wpeers: 1, wclients: 2},
		{werr: "expected IP"},
		{werr: "expected IP"},
	}

	urls := newEmbedURLs(false, 10)

	// setup defaults
	for i := range tests {
		tests[i].cfg = *embed.NewConfig()
		tests[i].cfg.Logger = "zap"
		tests[i].cfg.LogOutputs = []string{"/dev/null"}
	}

	setupEmbedCfg(&tests[0].cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	tests[0].cfg.AdvertiseClientUrls = nil
	tests[1].cfg.TickMs = tests[2].cfg.ElectionMs - 1
	tests[2].cfg.ElectionMs = 999999
	setupEmbedCfg(&tests[3].cfg, []url.URL{urls[2]}, []url.URL{urls[3]})
	setupEmbedCfg(&tests[4].cfg, []url.URL{urls[4]}, []url.URL{urls[5], urls[6]})
	setupEmbedCfg(&tests[5].cfg, []url.URL{urls[7], urls[8]}, []url.URL{urls[9]})

	dnsURL, _ := url.Parse("http://whatever.test:12345")
	tests[6].cfg.ListenClientUrls = []url.URL{*dnsURL}
	tests[7].cfg.ListenPeerUrls = []url.URL{*dnsURL}

	dir := filepath.Join(t.TempDir(), "embed-etcd")

	for i, tt := range tests {
		tests[i].cfg.Dir = dir
		e, err := embed.StartEtcd(&tests[i].cfg)
		if e != nil {
			<-e.Server.ReadyNotify() // wait for e.Server to join the cluster
		}
		if tt.werr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.werr) {
				t.Errorf("%d: expected error with %q, got %v", i, tt.werr, err)
			}
			if e != nil {
				e.Close()
			}
			continue
		}
		if err != nil {
			t.Errorf("%d: expected success, got error %v", i, err)
			continue
		}
		if len(e.Peers) != tt.wpeers {
			t.Errorf("%d: expected %d peers, got %d", i, tt.wpeers, len(e.Peers))
		}
		if len(e.Clients) != tt.wclients {
			t.Errorf("%d: expected %d clients, got %d", i, tt.wclients, len(e.Clients))
		}
		e.Close()
		select {
		case err := <-e.Err():
			if err != nil {
				t.Errorf("#%d: unexpected error on close (%v)", i, err)
			}
		}
	}
}

func TestEmbedEtcdGracefulStopSecure(t *testing.T)   { testEmbedEtcdGracefulStop(t, true) }
func TestEmbedEtcdGracefulStopInsecure(t *testing.T) { testEmbedEtcdGracefulStop(t, false) }

// testEmbedEtcdGracefulStop ensures embedded server stops
// cutting existing transports.
func testEmbedEtcdGracefulStop(t *testing.T, secure bool) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	cfg := embed.NewConfig()
	if secure {
		cfg.ClientTLSInfo = testTLSInfo
		cfg.PeerTLSInfo = testTLSInfo
	}

	urls := newEmbedURLs(secure, 2)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})

	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")

	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	<-e.Server.ReadyNotify() // wait for e.Server to join the cluster

	clientCfg := clientv3.Config{
		Endpoints: []string{urls[0].String()},
	}
	if secure {
		clientCfg.TLS, err = testTLSInfo.ClientConfig()
		require.NoError(t, err)
	}
	cli, err := integration.NewClient(t, clientCfg)
	require.NoError(t, err)
	defer cli.Close()

	// open watch connection
	cli.Watch(t.Context(), "foo")

	donec := make(chan struct{})
	go func() {
		e.Close()
		close(donec)
	}()
	select {
	case <-donec:
	case <-time.After(2*time.Second + e.Server.Cfg.ReqTimeout()):
		t.Fatalf("took too long to close server")
	}
	err = <-e.Err()
	require.NoError(t, err)
}

func TestEmbedEtcdServerStopSecure(t *testing.T)   { testEmbedEtcdServerStop(t, true) }
func TestEmbedEtcdServerStopInsecure(t *testing.T) { testEmbedEtcdServerStop(t, false) }

// testEmbedEtcdServerStop ensures that the server can stop by itself, as it does
// when its member is removed, while it serves gRPC and HTTP requests, and that
// this is not reported as a failure to serve.
func testEmbedEtcdServerStop(t *testing.T, secure bool) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	cfg := embed.NewConfig()
	if secure {
		cfg.ClientTLSInfo = testTLSInfo
		cfg.PeerTLSInfo = testTLSInfo
	}
	urls := newEmbedURLs(secure, 2)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")
	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	defer e.Close()
	<-e.Server.ReadyNotify()

	clientCfg := clientv3.Config{Endpoints: []string{urls[0].String()}}
	scheme := "http"
	if secure {
		scheme = "https"
		clientCfg.TLS, err = testTLSInfo.ClientConfig()
		require.NoError(t, err)
	}
	cli, err := integration.NewClient(t, clientCfg)
	require.NoError(t, err)
	defer cli.Close()
	tr := &http.Transport{
		TLSClientConfig: clientCfg.TLS,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", urls[0].Host)
		},
	}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr}
	var served atomic.Int64
	get := func(ctx context.Context, path string) {
		req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://localhost"+path, nil)
		if rerr != nil {
			return
		}
		if resp, rerr := hc.Do(req); rerr == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				served.Add(1)
			}
		}
	}

	stopc := make(chan struct{})
	var wg sync.WaitGroup
	for _, op := range []func(context.Context){
		func(ctx context.Context) { cli.Get(ctx, "foo", clientv3.WithSerializable()) },
		func(ctx context.Context) { cli.Status(ctx, urls[0].String()) },
		func(ctx context.Context) { get(ctx, "/version") },
		func(ctx context.Context) { get(ctx, "/health?serializable=true") },
	} {
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopc:
						return
					default:
					}
					ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
					op(ctx)
					cancel()
				}
			}()
		}
	}
	time.Sleep(500 * time.Millisecond)

	donec := make(chan struct{})
	go func() {
		e.Server.HardStop()
		close(donec)
	}()
	select {
	case <-donec:
	case <-time.After(10 * time.Second):
		t.Fatal("took too long to stop the server")
	}
	time.Sleep(500 * time.Millisecond) // the requests go on
	close(stopc)
	wg.Wait()
	require.Positive(t, served.Load(), "no HTTP request was served before the stop")

	select {
	case err := <-e.Err():
		t.Fatalf("the stop was reported as a failure to serve: %v", err)
	default:
	}
}

// TestEmbedEtcdHealthAfterServerStop asks for the health of a server that stopped
// by itself at the metrics URL: the check should fail, and not panic.
func TestEmbedEtcdHealthAfterServerStop(t *testing.T) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	cfg := embed.NewConfig()
	urls := newEmbedURLs(false, 3)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	cfg.ListenMetricsUrls = []url.URL{urls[2]}
	cfg.AuthToken = "jwt,pub-key=../../fixtures/server.crt,priv-key=../../fixtures/server.key.insecure,sign-method=RS256,ttl=60s"
	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")
	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	defer e.Close()
	<-e.Server.ReadyNotify()

	cli, err := integration.NewClient(t, clientv3.Config{Endpoints: []string{urls[0].String()}})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.UserAdd(t.Context(), "root", "123")
	require.NoError(t, err)
	_, err = cli.UserGrantRole(t.Context(), "root", "root")
	require.NoError(t, err)
	_, err = cli.AuthEnable(t.Context())
	require.NoError(t, err)

	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", urls[2].Host)
		},
	}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	health := func() int {
		resp, herr := hc.Get("http://localhost/health?serializable=true")
		require.NoError(t, herr)
		resp.Body.Close()
		return resp.StatusCode
	}
	require.Equal(t, http.StatusOK, health())
	e.Server.HardStop()
	require.Equal(t, http.StatusServiceUnavailable, health())
}

// TestEmbedEtcdServerStopUnreadMetrics ensures that clients which do not read
// the metrics they ask for do not hold up the server's stop.
func TestEmbedEtcdServerStopUnreadMetrics(t *testing.T) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	cfg := embed.NewConfig()
	urls := newEmbedURLs(false, 2)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")
	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	defer e.Close()
	<-e.Server.ReadyNotify()

	// Read a different part of the answers on each connection, so that some
	// handlers are blocked in a write, and not only the server around them.
	for i := 0; i < 32; i++ {
		conn, derr := net.Dial("unix", urls[0].Host)
		require.NoError(t, derr)
		defer conn.Close()
		go func() {
			for j := 0; j < 100; j++ {
				if _, werr := io.WriteString(conn, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"); werr != nil {
					return
				}
			}
		}()
		_, err = io.ReadFull(conn, make([]byte, 1+i*8192))
		require.NoError(t, err)
	}
	time.Sleep(500 * time.Millisecond)
	donec := make(chan struct{})
	go func() {
		e.Server.HardStop()
		close(donec)
	}()
	select {
	case <-donec:
	case <-time.After(10 * time.Second):
		t.Fatal("took too long to stop the server")
	}
}

func newEmbedURLs(secure bool, n int) (urls []url.URL) {
	scheme := "unix"
	if secure {
		scheme = "unixs"
	}
	for i := 0; i < n; i++ {
		u, _ := url.Parse(fmt.Sprintf("%s://localhost:%d%06d", scheme, os.Getpid(), i))
		urls = append(urls, *u)
	}
	return urls
}

func setupEmbedCfg(cfg *embed.Config, curls []url.URL, purls []url.URL) {
	cfg.Logger = "zap"
	cfg.LogOutputs = []string{"/dev/null"}

	cfg.ClusterState = "new"
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = curls, curls
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = purls, purls
	cfg.InitialCluster = ""
	for i := range purls {
		cfg.InitialCluster += ",default=" + purls[i].String()
	}
	cfg.InitialCluster = cfg.InitialCluster[1:]
}

func TestEmbedEtcdAutoCompactionRetentionRetained(t *testing.T) {
	cfg := embed.NewConfig()
	urls := newEmbedURLs(false, 2)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")

	cfg.AutoCompactionRetention = "2"

	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	autoCompactionRetention := e.Server.Cfg.AutoCompactionRetention
	durationToCompare, _ := time.ParseDuration("2h0m0s")
	assert.Equal(t, durationToCompare, autoCompactionRetention)
	e.Close()
}

func TestEmbedEtcdStopDuringBootstrapping(t *testing.T) {
	integration.BeforeTest(t, integration.WithFailpoint("beforePublishing", `sleep("2s")`))

	done := make(chan struct{})
	go func() {
		defer close(done)

		cfg := embed.NewConfig()
		urls := newEmbedURLs(false, 2)
		setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
		cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")

		e, err := embed.StartEtcd(cfg)
		if err != nil {
			t.Errorf("Failed to start etcd, got error %v", err)
		}
		defer e.Close()

		go func() {
			time.Sleep(time.Second)
			e.Server.Stop()
			t.Log("Stopped server during bootstrapping")
		}()

		select {
		case <-e.Server.ReadyNotify():
			t.Log("Server is ready!")
		case <-e.Server.StopNotify():
			t.Log("Server is stopped")
		case <-time.After(20 * time.Second):
			e.Server.Stop() // trigger a shutdown
			t.Error("Server took too long to start!")
		}
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Error("timeout in bootstrapping etcd")
	}
}

func TestEmbedEtcdSelfStopStalledWatchSecure(t *testing.T) { testEmbedEtcdStalledWatch(t, true, false) }
func TestEmbedEtcdSelfStopStalledWatchInsecure(t *testing.T) {
	testEmbedEtcdStalledWatch(t, false, false)
}
func TestEmbedEtcdCloseStalledWatchSecure(t *testing.T) { testEmbedEtcdStalledWatch(t, true, true) }

// testEmbedEtcdStalledWatch ensures that a client which does not read its watch
// does not hold up the stop of the server, by itself or by closing the Etcd.
// With TLS, the gRPC server serves connections of an http.Server.
func testEmbedEtcdStalledWatch(t *testing.T, secure, closeEtcd bool) {
	testutil.SkipTestIfShortMode(t, "Cannot start embedded cluster in --short tests")

	cfg := embed.NewConfig()
	if secure {
		cfg.ClientTLSInfo = testTLSInfo
		cfg.PeerTLSInfo = testTLSInfo
	}
	urls := newEmbedURLs(secure, 2)
	setupEmbedCfg(cfg, []url.URL{urls[0]}, []url.URL{urls[1]})
	cfg.Dir = filepath.Join(t.TempDir(), "embed-etcd")
	e, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	<-e.Server.ReadyNotify()

	clientCfg := clientv3.Config{Endpoints: []string{urls[0].String()}}
	if secure {
		clientCfg.TLS, err = testTLSInfo.ClientConfig()
		require.NoError(t, err)
	}
	cli, err := integration.NewClient(t, clientCfg)
	require.NoError(t, err)
	defer cli.Close()
	ws, err := pb.NewWatchClient(cli.ActiveConnection()).Watch(t.Context())
	require.NoError(t, err)
	require.NoError(t, ws.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{Key: []byte("big")}}}))
	val := string(make([]byte, 1<<20))
	for i := 0; i < 40; i++ {
		_, err = cli.Put(t.Context(), "big", val)
		require.NoError(t, err)
	}
	time.Sleep(time.Second)

	donec := make(chan struct{})
	go func() {
		defer close(donec)
		if closeEtcd {
			e.Close()
			return
		}
		e.Server.HardStop()
	}()
	select {
	case <-donec:
	case <-time.After(20 * time.Second):
		t.Fatal("took too long to stop the server")
	}
	if !closeEtcd {
		select {
		case err := <-e.Err():
			t.Fatalf("the stop was reported as a failure to serve: %v", err)
		default:
		}
		e.Close()
	}
}
