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

// TestCommitRaiseCrashFuzz crashes and restarts nodes at random, with
// snapshots and compaction. Each node has a live MemoryStorage (raft's) and a
// durable one (its disk). A Ready is written to disk in the order snapshot,
// entries, HardState, with a crash possible after each write; its messages are
// sent, and it is applied and Advanced, only after all of them. The
// application's state is a hash chain over the applied entries; it is durable
// only as the data of the disk's snapshot, and a restart reloads it from
// there, with Config.Applied the snapshot's index. The application takes its
// own snapshots at its applied index and compacts at or below its durable
// snapshot.
//
// lazy: a HardState that changes only the commit (MustSync false) is not
// written one time in two.
// split: the application's own CreateSnapshot and the Compact at its index are
// two writes, with a crash possible between (else one atomic write).
// lazy and split together are not run: a restart from an own snapshot that is
// durable without its compaction, with a commit below it, and Config.Applied
// at the snapshot, panics in appliedTo (with or without the commit raise).
//
// Checks: no panic; at most one leader per term; each node grants one vote
// per term; the application applies entries without gap or repeat; every
// node's state at an index is the same; after a restart the commit is an
// index some node had committed, with the same term there.
//
// FUZZ_ITERS sets the number of seeds per mode (default 60).

import (
	"crypto/sha256"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type crApp struct {
	applied uint64
	digest  string
}

type crNode struct {
	rn   *RawNode
	live *MemoryStorage
	disk *MemoryStorage
	app  crApp
}

func crClone(d *MemoryStorage) *MemoryStorage {
	ms := NewMemoryStorage()
	ms.hardState = proto.Clone(d.hardState).(*pb.HardState)
	ms.snapshot = proto.Clone(pb.EnsureSnapshot(d.snapshot)).(*pb.Snapshot)
	ms.ents = append([]*pb.Entry(nil), d.ents...)
	return ms
}

func TestCommitRaiseCrashFuzz(t *testing.T) {
	iters := 60
	if v := os.Getenv("FUZZ_ITERS"); v != "" {
		iters, _ = strconv.Atoi(v)
	}
	for _, mode := range []struct{ lazy, split bool }{{false, false}, {true, false}, {false, true}} {
		t.Run(fmt.Sprintf("lazy=%v,split=%v", mode.lazy, mode.split), func(t *testing.T) {
			for seed := 0; seed < iters; seed++ {
				for _, prevote := range []bool{false, true} {
					for _, n := range []int{3, 5} {
						runCommitRaiseFuzz(t, int64(seed), n, prevote, mode.lazy, mode.split)
					}
				}
			}
		})
	}
}

func runCommitRaiseFuzz(t *testing.T, seed int64, n int, prevote, lazy, split bool) {
	rng := rand.New(rand.NewSource(seed*7919 + int64(n)))
	ids := []uint64{}
	for i := 1; i <= n; i++ {
		ids = append(ids, uint64(i))
	}
	cs := &pb.ConfState{Voters: ids}
	cfg := func(id uint64, s *MemoryStorage, applied uint64) *Config {
		c := newTestConfig(id, 10, 1, s)
		c.PreVote = prevote
		c.CheckQuorum = rng.Intn(2) == 0
		c.Logger = discardLoggerCr{}
		c.Applied = applied
		if rng.Intn(2) == 0 {
			c.MaxSizePerMsg = 1
		}
		return c
	}
	fail := func(f string, a ...any) {
		t.Fatalf("seed %d n %d prevote %v lazy %v split %v: %s", seed, n, prevote, lazy, split, fmt.Sprintf(f, a...))
	}
	ns := map[uint64]*crNode{}
	for _, id := range ids {
		disk := newTestMemoryStorage(withPeers(ids...))
		live := crClone(disk)
		rn, err := NewRawNode(cfg(id, live, 0))
		if err != nil {
			t.Fatal(err)
		}
		ns[id] = &crNode{rn: rn, live: live, disk: disk}
	}
	var net []*pb.Message
	leaders := map[uint64]uint64{}
	votes := map[[2]uint64]uint64{}
	dig := map[uint64]string{}   // index -> application state after it
	eterm := map[uint64]uint64{} // index -> term of the committed entry
	maxCommit := uint64(0)       // highest index any node applied or installed

	restart := func(id uint64) {
		nd := ns[id]
		hs, _, _ := nd.disk.InitialState()
		fi, _ := nd.disk.FirstIndex()
		live := crClone(nd.disk)
		snap := live.snapshot
		nd.app = crApp{applied: snap.GetMetadata().GetIndex(), digest: string(snap.GetData())}
		func() {
			defer func() {
				if p := recover(); p != nil {
					fail("restart of %d panics: %v (disk hs %v, first %d, snap %d)", id, p, hs, fi, snap.GetMetadata().GetIndex())
				}
			}()
			rn, err := NewRawNode(cfg(id, live, nd.app.applied))
			if err != nil {
				t.Fatal(err)
			}
			nd.rn, nd.live = rn, live
		}()
		c := nd.rn.raft.raftLog.committed
		if hc := hs.GetCommit(); c > hc && c > maxCommit {
			fail("node %d restarts at commit %d above anything committed (%d)", id, c, maxCommit)
		}
		if tm, ok := eterm[c]; ok {
			if got, err := nd.rn.raft.raftLog.term(c); err == nil && got != tm {
				fail("node %d restarts at commit %d with term %d, committed term %d", id, c, got, tm)
			}
		}
	}
	checkLeaders := func() {
		for _, id := range ids {
			st := ns[id].rn.raft
			if st.raftLog.committed > maxCommit {
				maxCommit = st.raftLog.committed
			}
			if st.state == StateLeader {
				if l, ok := leaders[st.Term]; ok && l != id {
					fail("two leaders at term %d: %d and %d", st.Term, l, id)
				}
				leaders[st.Term] = id
			}
		}
	}
	record := func(i uint64, d string) {
		if c, ok := dig[i]; ok && c != d {
			fail("state at %d diverges", i)
		}
		dig[i] = d
		if i > maxCommit {
			maxCommit = i
		}
	}
	defer func() {
		if r := recover(); r != nil {
			fail("panic: %v", r)
		}
	}()
	for step := 0; step < 3000; step++ {
		id := ids[rng.Intn(n)]
		nd := ns[id]
		switch r := rng.Intn(100); {
		case r < 22:
			nd.rn.Tick()
		case r < 28:
			_ = nd.rn.Propose([]byte(fmt.Sprintf("p%d-%d", seed, step)))
		case r < 62:
			if len(net) == 0 {
				continue
			}
			i := rng.Intn(len(net))
			m := net[i]
			if rng.Intn(4) != 0 {
				net = append(net[:i], net[i+1:]...)
			}
			_ = ns[m.GetTo()].rn.Step(m)
		case r < 66:
			if len(net) > 0 {
				i := rng.Intn(len(net))
				net = append(net[:i], net[i+1:]...)
			}
		case r < 70:
			// the application snapshots its state at its applied index
			a := nd.app.applied
			if a <= nd.disk.snapshot.GetMetadata().GetIndex() || a <= nd.live.snapshot.GetMetadata().GetIndex() {
				continue
			}
			data := []byte(nd.app.digest)
			if _, err := nd.disk.CreateSnapshot(a, cs, data); err != nil {
				fail("disk CreateSnapshot: %v", err)
			}
			if split && rng.Intn(4) == 0 {
				restart(id)
				continue
			}
			if !split || rng.Intn(2) == 0 {
				if err := nd.disk.Compact(a); err != nil && err != ErrCompacted {
					fail("%v", err)
				}
				_, _ = nd.live.CreateSnapshot(a, cs, data)
				_ = nd.live.Compact(a)
			} else {
				_, _ = nd.live.CreateSnapshot(a, cs, data)
			}
		case r < 72:
			// compact at or below the durable snapshot
			si := nd.disk.snapshot.GetMetadata().GetIndex()
			fi, _ := nd.disk.FirstIndex()
			if si < fi {
				continue
			}
			j := fi + uint64(rng.Intn(int(si-fi+1)))
			_ = nd.disk.Compact(j)
			_ = nd.live.Compact(j)
		case r < 74:
			// the leader gives up on a snapshot (the follower may have crashed)
			if nd.rn.raft.state == StateLeader {
				for _, o := range ids {
					if o != id && nd.rn.raft.trk.Progress[o] != nil && nd.rn.raft.trk.Progress[o].State.String() == "StateSnapshot" {
						nd.rn.ReportSnapshot(o, SnapshotFailure)
					}
				}
			}
		default:
			if !nd.rn.HasReady() {
				continue
			}
			rd := nd.rn.Ready()
			crashAt := rng.Intn(10) // 0: after snapshot, 1: after entries, 2: after HardState
			snap := !IsEmptySnap(rd.Snapshot)
			if snap {
				if err := nd.disk.ApplySnapshot(rd.Snapshot); err != nil {
					fail("disk ApplySnapshot: %v", err)
				}
				if crashAt == 0 {
					restart(id)
					continue
				}
			}
			if err := nd.disk.Append(rd.Entries); err != nil {
				fail("disk append: %v", err)
			}
			if crashAt == 1 {
				restart(id)
				continue
			}
			if !IsEmptyHardState(rd.HardState) && (!lazy || rd.MustSync || rng.Intn(2) == 0) {
				_ = nd.disk.SetHardState(rd.HardState)
			}
			if crashAt == 2 {
				restart(id)
				continue
			}
			// live storage
			if snap {
				_ = nd.live.ApplySnapshot(rd.Snapshot)
			}
			_ = nd.live.Append(rd.Entries)
			if !IsEmptyHardState(rd.HardState) {
				_ = nd.live.SetHardState(rd.HardState)
			}
			for _, m := range rd.Messages {
				if m.GetType() == pb.MsgVoteResp && !m.GetReject() {
					k := [2]uint64{m.GetFrom(), m.GetTerm()}
					if c, ok := votes[k]; ok && c != m.GetTo() {
						fail("node %d granted votes at term %d to %d and %d", m.GetFrom(), m.GetTerm(), c, m.GetTo())
					}
					votes[k] = m.GetTo()
				}
			}
			net = append(net, rd.Messages...)
			// apply
			if snap {
				si := rd.Snapshot.GetMetadata().GetIndex()
				if si <= nd.app.applied {
					fail("node %d installs snapshot %d at applied %d", id, si, nd.app.applied)
				}
				nd.app = crApp{applied: si, digest: string(rd.Snapshot.GetData())}
				record(si, nd.app.digest)
			}
			for _, e := range rd.CommittedEntries {
				if e.GetIndex() != nd.app.applied+1 {
					fail("node %d applies %d at applied %d", id, e.GetIndex(), nd.app.applied)
				}
				h := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%x", nd.app.digest, e.GetTerm(), e.GetData())))
				nd.app = crApp{applied: e.GetIndex(), digest: string(h[:8])}
				if tm, ok := eterm[e.GetIndex()]; ok && tm != e.GetTerm() {
					fail("index %d committed at terms %d and %d", e.GetIndex(), tm, e.GetTerm())
				}
				eterm[e.GetIndex()] = e.GetTerm()
				record(e.GetIndex(), nd.app.digest)
			}
			nd.rn.Advance(rd)
		}
		checkLeaders()
	}
}

type discardLoggerCr struct{}

func (discardLoggerCr) Debug(v ...interface{})                   {}
func (discardLoggerCr) Debugf(format string, v ...interface{})   {}
func (discardLoggerCr) Error(v ...interface{})                   {}
func (discardLoggerCr) Errorf(format string, v ...interface{})   {}
func (discardLoggerCr) Info(v ...interface{})                    {}
func (discardLoggerCr) Infof(format string, v ...interface{})    {}
func (discardLoggerCr) Warning(v ...interface{})                 {}
func (discardLoggerCr) Warningf(format string, v ...interface{}) {}
func (discardLoggerCr) Fatal(v ...interface{})                   { panic(fmt.Sprint(v...)) }
func (discardLoggerCr) Fatalf(format string, v ...interface{})   { panic(fmt.Sprintf(format, v...)) }
func (discardLoggerCr) Panic(v ...interface{})                   { panic(fmt.Sprint(v...)) }
func (discardLoggerCr) Panicf(format string, v ...interface{})   { panic(fmt.Sprintf(format, v...)) }
