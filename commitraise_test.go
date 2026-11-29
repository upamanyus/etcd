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

package raft

import (
	"fmt"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// TestRestartCommitBelowSnapshot restarts a node from a MemoryStorage holding
// a snapshot at index 6, entries 7 and 8, and a HardState whose commit is
// below, at, or above 6 (or no HardState at all). Every entry up to the
// snapshot is committed, so the node comes up with a commit of at least 6; a
// stored commit at or above 6 is kept, and so are the stored term and vote.
// The applied index is 6 or Config.Applied, and the first committed entry
// handed back is the one after it.
func TestRestartCommitBelowSnapshot(t *testing.T) {
	for _, tt := range []struct {
		hs      *pb.HardState // nil: no HardState stored
		applied uint64
		want    uint64
	}{
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(1))}, want: 6},
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(0))}, want: 6},
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(1))}, applied: 6, want: 6},
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(6))}, want: 6},
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(7))}, want: 7},
		{hs: &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(2)), Commit: new(uint64(8))}, applied: 7, want: 8},
		{hs: nil, want: 6},
		{hs: nil, applied: 6, want: 6},
	} {
		name := fmt.Sprintf("commit=%d,applied=%d", tt.hs.GetCommit(), tt.applied)
		if tt.hs == nil {
			name = fmt.Sprintf("no-hardstate,applied=%d", tt.applied)
		}
		t.Run(name, func(t *testing.T) {
			s := NewMemoryStorage()
			if err := s.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{
				Index:     new(uint64(6)),
				Term:      new(uint64(1)),
				ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := s.Append(index(7).terms(1, 1)); err != nil {
				t.Fatal(err)
			}
			if tt.hs != nil {
				if err := s.SetHardState(tt.hs); err != nil {
					t.Fatal(err)
				}
			}
			c := newTestConfig(1, 10, 1, s)
			c.Applied = tt.applied
			rn, err := NewRawNode(c)
			if err != nil {
				t.Fatal(err)
			}
			if got := rn.raft.raftLog.committed; got != tt.want {
				t.Fatalf("commit: got %d, want %d", got, tt.want)
			}
			if got := rn.raft.Term; got != 1 {
				t.Fatalf("term: got %d, want 1", got)
			}
			if got, want := rn.raft.Vote, tt.hs.GetVote(); got != want {
				t.Fatalf("vote: got %d, want %d", got, want)
			}
			applied := max(tt.applied, 6)
			if got := rn.raft.raftLog.applied; got != applied {
				t.Fatalf("applied: got %d, want %d", got, applied)
			}
			var ents []*pb.Entry
			if rn.HasReady() {
				ents = rn.Ready().CommittedEntries
			}
			if uint64(len(ents)) != tt.want-applied {
				t.Fatalf("committed entries: got %d, want %d", len(ents), tt.want-applied)
			}
			if len(ents) > 0 && ents[0].GetIndex() != applied+1 {
				t.Fatalf("first committed entry: got %d, want %d", ents[0].GetIndex(), applied+1)
			}
		})
	}
}

// TestRestartAfterSnapshotWrittenWithoutHardState runs three RawNodes. Node 3
// is cut off while the leader commits entries 2-6 and compacts its log at 6,
// so that node 3 catches up through a snapshot. Node 3's application writes
// the snapshot Ready the way etcd does (the snapshot first, then the entries
// and the HardState) and crashes after the snapshot is durable: its storage
// holds the snapshot at 6 with the previous HardState, commit 1. A node's
// MemoryStorage is its durable state.
//
// Node 3 restarts from that storage at commit 6, the snapshot's index. Once
// the leader learns that the snapshot was not applied, node 3 catches up and
// agrees with the leader on the entries the leader commits next.
func TestRestartAfterSnapshotWrittenWithoutHardState(t *testing.T) {
	type member struct {
		rn *RawNode
		s  *MemoryStorage
	}
	ms := map[uint64]*member{}
	for id := uint64(1); id <= 3; id++ {
		s := newTestMemoryStorage(withPeers(1, 2, 3))
		rn, err := NewRawNode(newTestConfig(id, 10, 1, s))
		if err != nil {
			t.Fatal(err)
		}
		ms[id] = &member{rn: rn, s: s}
	}
	cut := false   // node 3 is cut off
	crash := false // node 3 crashes in its next snapshot Ready
	crashed := false
	restart := func() {
		defer func() {
			if p := recover(); p != nil {
				t.Fatalf("restart panics: %v", p)
			}
		}()
		m := ms[3]
		rn, err := NewRawNode(newTestConfig(3, 10, 1, m.s))
		if err != nil {
			t.Fatal(err)
		}
		m.rn = rn
	}
	stabilize := func() {
		for busy := true; busy; {
			busy = false
			var msgs []*pb.Message
			for id := uint64(1); id <= 3; id++ {
				m := ms[id]
				if !m.rn.HasReady() {
					continue
				}
				busy = true
				rd := m.rn.Ready()
				snap := !IsEmptySnap(rd.Snapshot)
				if id == 3 && crash && snap {
					// the snapshot is durable, the rest of the Ready is lost
					crash, crashed = false, true
					if err := m.s.ApplySnapshot(rd.Snapshot); err != nil {
						t.Fatal(err)
					}
					restart()
					continue
				}
				if snap {
					if err := m.s.ApplySnapshot(rd.Snapshot); err != nil {
						t.Fatal(err)
					}
				}
				if err := m.s.Append(rd.Entries); err != nil {
					t.Fatal(err)
				}
				if !IsEmptyHardState(rd.HardState) {
					if err := m.s.SetHardState(rd.HardState); err != nil {
						t.Fatal(err)
					}
				}
				msgs = append(msgs, rd.Messages...)
				m.rn.Advance(rd)
			}
			for _, msg := range msgs {
				if cut && (msg.GetFrom() == 3 || msg.GetTo() == 3) {
					continue
				}
				_ = ms[msg.GetTo()].rn.Step(msg)
			}
		}
	}

	if err := ms[1].rn.Campaign(); err != nil {
		t.Fatal(err)
	}
	stabilize()
	cut = true
	for i := 0; i < 5; i++ {
		if err := ms[1].rn.Propose([]byte(fmt.Sprintf("a%d", i))); err != nil {
			t.Fatal(err)
		}
		stabilize()
	}
	// the leader snapshots and compacts its log at its applied index, 6
	ld := ms[1]
	ai := ld.rn.raft.raftLog.applied
	if ai != 6 {
		t.Fatalf("leader applied: got %d, want 6", ai)
	}
	if _, err := ld.s.CreateSnapshot(ai, &pb.ConfState{Voters: []uint64{1, 2, 3}}, []byte("state")); err != nil {
		t.Fatal(err)
	}
	if err := ld.s.Compact(ai); err != nil {
		t.Fatal(err)
	}
	cut, crash = false, true
	for i := 0; i < 3 && !crashed; i++ {
		ld.rn.Tick()
		stabilize()
	}
	if !crashed {
		t.Fatal("node 3 got no snapshot")
	}
	hs, _, err := ms[3].s.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	if hs.GetCommit() != 1 {
		t.Fatalf("node 3's durable commit: got %d, want 1", hs.GetCommit())
	}
	if got := ms[3].rn.raft.raftLog.committed; got != ai {
		t.Fatalf("node 3's commit after restart: got %d, want %d", got, ai)
	}

	ld.rn.ReportSnapshot(3, SnapshotFailure) // the crashed node never acknowledged it
	if err := ld.rn.Propose([]byte("b")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		ld.rn.Tick()
		stabilize()
	}
	if ld.rn.raft.state != StateLeader {
		t.Fatalf("node 1 is no longer leader: %v", ld.rn.raft.state)
	}
	c := ld.rn.raft.raftLog.committed
	if c != ai+1 {
		t.Fatalf("leader commit: got %d, want %d", c, ai+1)
	}
	if got := ms[3].rn.raft.raftLog.committed; got != c {
		t.Fatalf("node 3's commit: got %d, want %d", got, c)
	}
	t1, err1 := ld.rn.raft.raftLog.term(c)
	t3, err3 := ms[3].rn.raft.raftLog.term(c)
	if err1 != nil || err3 != nil || t1 != t3 {
		t.Fatalf("term at %d: leader %d (%v), node 3 %d (%v)", c, t1, err1, t3, err3)
	}
}
