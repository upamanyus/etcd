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

package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"

	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

// The raw dump prints a SnapDropType record with the commit above which it drops snapshot records.
func Test_printRecSnapDrop(t *testing.T) {
	hs := &raftpb.HardState{Term: new(uint64(3)), Commit: new(uint64(5))}
	data := append([]byte("\xffwal-snapdrop\x00"), pbutil.MustMarshalMessage(hs)...)
	var out bytes.Buffer
	printRec(&walpb.Record{Type: new(wal.SnapDropType), Data: data}, nil, &out)
	assert.Contains(t, out.String(), "SnapDrop: snapshots above commit 5 dropped")
}
