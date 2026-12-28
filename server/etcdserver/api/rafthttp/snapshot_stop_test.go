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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/api/v3/version"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/raft/v3/raftpb"
)

// TestTransportStopEndsSnapshotReceive checks that once Stop returns, a
// snapshot that was still being received can no longer write to the snapshot
// directory, even if its sender goes on.
func TestTransportStopEndsSnapshotReceive(t *testing.T) {
	t.Run("http1", func(t *testing.T) { testTransportStopEndsSnapshotReceive(t, false) })
	t.Run("http2", func(t *testing.T) { testTransportStopEndsSnapshotReceive(t, true) })
}

func testTransportStopEndsSnapshotReceive(t *testing.T, http2 bool) {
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
	if http2 {
		srv.EnableHTTP2 = true
		srv.StartTLS()
	} else {
		srv.Start()
	}
	defer srv.Close()

	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest(http.MethodPost, srv.URL, pr)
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

	stopped := make(chan struct{})
	go func() { tr.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop waits for a sender that has stalled")
	}

	// the sender finishes after Stop
	go func() { pw.Write([]byte("second half")); pw.Close() }()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the receive did not end")
	}
	require.Empty(t, names(), "a receive wrote the snapshot directory after Stop returned")
}
