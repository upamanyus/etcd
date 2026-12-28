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

package rafthttp

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/api/v3/version"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
)

// TestTransportStopEndsSnapshotReceive checks that Stop ends a snapshot that is
// still being received: it returns, whether the sender has stalled or goes on
// sending, and the receive no longer writes to the snapshot directory. A stalled
// sender is ended by the read timeout that peer listeners set.
func TestTransportStopEndsSnapshotReceive(t *testing.T) {
	for _, http2 := range []bool{false, true} {
		// the scheme of etcd's peer listener, or none for a plain listener
		for _, scheme := range []string{"", "http", "unix"} {
			for _, active := range []bool{false, true} {
				if scheme == "" && !active {
					continue // no read timeout: nothing ends a stalled sender
				}
				t.Run(fmt.Sprintf("http2=%v,scheme=%v,active=%v", http2, scheme, active), func(t *testing.T) {
					t.Parallel()
					testTransportStopEndsSnapshotReceive(t, http2, scheme, active)
				})
			}
		}
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// pausingListener's connections pause before every read, so that Stop is called
// between two reads and not during one. The next read then sets a new deadline.
type pausingListener struct{ net.Listener }

func (l pausingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return pausingConn{c}, nil
}

type pausingConn struct{ net.Conn }

func (c pausingConn) Read(p []byte) (int, error) {
	time.Sleep(5 * time.Millisecond)
	return c.Conn.Read(p)
}

func testTransportStopEndsSnapshotReceive(t *testing.T, http2 bool, scheme string, active bool) {
	d := t.TempDir()
	tr := &Transport{Logger: zaptest.NewLogger(t), ID: types.ID(1), ClusterID: types.ID(1), Raft: &fakeRaft{}}
	require.NoError(t, tr.Start())
	h := newSnapshotHandler(tr, tr.Raft, snap.New(zaptest.NewLogger(t), d), types.ID(1))
	returned := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		assert.Equal(t, http2, r.ProtoMajor == 2)
		h.ServeHTTP(w, r)
	}))
	if scheme != "" {
		// as embed's peer listeners: every read sets a new deadline
		srv.Listener.Close()
		addr := "127.0.0.1:0"
		if scheme == "unix" {
			addr = filepath.Join(t.TempDir(), "s")
		}
		l, err := transport.NewListenerWithOpts(addr, scheme, transport.WithTimeout(ConnReadTimeout, ConnWriteTimeout))
		require.NoError(t, err)
		srv.Listener = pausingListener{l}
	}
	if http2 {
		srv.EnableHTTP2 = true
		srv.StartTLS()
	} else {
		srv.Start()
	}
	defer srv.Close()
	url := srv.URL
	if scheme == "unix" {
		_, addr, _ := strings.Cut(url, "://")
		url = strings.TrimSuffix(url, addr) + "example.com" // a name in httptest's certificate
		srv.Client().Transport.(*http.Transport).DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "unix", srv.Listener.Addr().String())
		}
	}

	pr, pw := io.Pipe()
	defer pw.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, pr)
	require.NoError(t, err)
	req.Header.Set("X-Etcd-Cluster-ID", types.ID(1).String())
	req.Header.Set("X-Server-Version", version.Version)
	req.Header.Set("X-Min-Cluster-Version", version.MinClusterVersion)
	go func() {
		if resp, derr := srv.Client().Do(req); derr == nil {
			resp.Body.Close()
		}
	}()
	m := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), To: new(uint64(1)), Snapshot: &raftpb.Snapshot{}}
	require.NoError(t, (&messageEncoder{w: pw}).encode(m))
	_, err = pw.Write([]byte("first half"))
	require.NoError(t, err)
	names := func() (ns []string) {
		es, rerr := os.ReadDir(d)
		require.NoError(t, rerr)
		for _, e := range es {
			ns = append(ns, e.Name())
		}
		return ns
	}
	require.Eventually(t, func() bool { return len(names()) == 1 }, 5*time.Second, time.Millisecond)
	if active {
		go io.Copy(pw, zeroReader{})
		time.Sleep(20 * time.Millisecond)
	}

	stopped := make(chan struct{})
	go func() { tr.Stop(); close(stopped) }()
	select {
	case <-stopped:
	// a read from a stalled sender lasts ConnReadTimeout
	case <-time.After(ConnReadTimeout + 5*time.Second):
		t.Fatal("Stop waits for the sender")
	}

	if !active {
		// the sender finishes after Stop
		go func() { pw.Write([]byte("second half")); pw.Close() }()
	}
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the receive did not end")
	}
	require.Empty(t, names(), "a receive wrote the snapshot directory after Stop returned")
}
