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

package embed

import (
	"net"
	"net/url"
	"testing"
	"time"

	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/storage/datadir"
	"go.etcd.io/etcd/server/v3/storage/wal"
)

func freeLocalURL(t *testing.T) url.URL {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	u, err := url.Parse("http://" + l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return *u
}

// TestStartEtcdUnsavedWAL: a member that crashed after creating its WAL and before its first
// Save completed starts on the first try: bootstrap discards the unsaved WAL and bootstraps the
// member as new, so StartEtcd must load the initial cluster configuration.
func TestStartEtcdUnsavedWAL(t *testing.T) {
	dir := t.TempDir()
	pu, cu := freeLocalURL(t), freeLocalURL(t)
	cfg := NewConfig()
	cfg.Name = "m1"
	cfg.Dir = dir
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{pu}, []url.URL{pu}
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{cu}, []url.URL{cu}
	cfg.InitialCluster = "m1=" + pu.String()

	// What bootstrapNewWAL's wal.Create leaves before the first Save.
	w, err := wal.Create(zaptest.NewLogger(t), datadir.ToWALDir(dir), []byte{})
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}

	e, err := StartEtcd(cfg)
	if err != nil {
		t.Fatalf("StartEtcd on an unsaved WAL: %v", err)
	}
	defer e.Close()
	select {
	case <-e.Server.ReadyNotify():
	case err := <-e.Err():
		t.Fatal(err)
	case <-time.After(10 * time.Second):
		t.Fatal("not ready")
	}
}
