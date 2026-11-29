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

package wal_test

// TestRestartAfterDroppedSnapshotRecord: a received snapshot's record that a crash left without its
// hard state (SaveSnap, then SIGKILL before Save) is dropped at the next restart (it is above the
// commit, so not a valid snapshot entry). Before the drop was made durable, a later Save whose commit
// passed the record's index revived it: the next restart opened the WAL at it, ReadAll cleared the
// entries read before it (its index is above the commit saved before it) and raft.RestartNode panicked
// ("state.commit 13 is out of range [10, 10]").
//
// Cluster: voters {1..5}; F = 1. Phases, each in a child process (this test binary re-run with
// SNAPDROP_PHASE set); a crash is the child sending itself SIGKILL:
//
//	init: F's durable state after term 1: a WAL snapshot record 1@1 (conf {1..5}), entries 2..12 @t1,
//	      HardState{Term 1, Commit 5}.
//	run1: restart. F steps MsgApp from leader 3 of term 2 (prev 7@1, entries 8..10@2, commit 5) into its
//	      unstable log, then MsgSnap 10@1 from leader 2 of term 3: matchTerm(10, 1) fails against the
//	      unstable term 2 at 10, so raft restores. Ready: snapshot 10@1, HardState{3,0,10}, no entries.
//	      etcd's raft loop: SaveSnap -> [SIGKILL, gofail raftAfterSaveSnap] -> Save.
//	run2: restart: the record 10 > commit 5 is dropped; ReadAll = 2..12@1, commit 5. Leader 2 sends
//	      MsgApp prev 10@1, entries 11@1 12@1 13@3, commit 13; F saves Save(hs{3,0,13}, [13@3]), SIGKILL.
//	run3: restart: the record 10 must stay dropped; raft restarts at commit 13 with entries 2..13.

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

func u(x uint64) *uint64 { return &x }

func ent(i, t uint64) *pb.Entry {
	return &pb.Entry{Index: u(i), Term: u(t), Type: pb.EntryNormal.Enum()}
}

func ents(lo, hi, t uint64) []*pb.Entry {
	var es []*pb.Entry
	for i := lo; i <= hi; i++ {
		es = append(es, ent(i, t))
	}
	return es
}

var conf = &pb.ConfState{Voters: []uint64{1, 2, 3, 4, 5}}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var lg = zap.NewNop()

func idx(es []*pb.Entry) string {
	var s []string
	for _, e := range es {
		s = append(s, fmt.Sprintf("%d@%d", e.GetIndex(), e.GetTerm()))
	}
	return "[" + strings.Join(s, " ") + "]"
}

// bootstrap: recoverSnapshot (ValidSnapshotEntries, the newest record) + openWALFromSnapshot (wal.Open,
// ReadAll) + bootstrappedWAL.MemoryStorage.
func bootstrap(dir string) (*wal.WAL, *pb.HardState, *raft.MemoryStorage) {
	ws, err := wal.ValidSnapshotEntries(lg, filepath.Join(dir, "wal"))
	must(err)
	rec := ws[newestRecord(ws)]
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: u(rec.GetIndex()), Term: u(rec.GetTerm()), ConfState: rec.ConfState}}
	w, err := wal.Open(lg, filepath.Join(dir, "wal"), &walpb.Snapshot{Index: u(rec.GetIndex()), Term: u(rec.GetTerm())})
	must(err)
	_, st, es, err := w.ReadAll()
	must(err)
	must(w.RecordSnapshotDrop())
	fmt.Printf("  bootstrap: valid records %v, newest %d@%d; ReadAll: hardstate{term %d vote %d commit %d} entries %s\n",
		recs(ws), rec.GetIndex(), rec.GetTerm(), st.GetTerm(), st.GetVote(), st.GetCommit(), idx(es))
	ms := raft.NewMemoryStorage()
	if rec.GetIndex() != 0 {
		must(ms.ApplySnapshot(snap))
	}
	must(ms.SetHardState(st))
	must(ms.Append(es))
	return w, st, ms
}

func recs(ws []*walpb.Snapshot) string {
	var s []string
	for _, r := range ws {
		s = append(s, fmt.Sprintf("%d@%d", r.GetIndex(), r.GetTerm()))
	}
	return strings.Join(s, ",")
}

func cfg(ms *raft.MemoryStorage) *raft.Config {
	// etcdserver raftConfig
	return &raft.Config{ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: ms, MaxSizePerMsg: 1024 * 1024,
		MaxInflightMsgs: 4096 / 8, CheckQuorum: true, PreVote: true}
}

// persist: raftNode.start's order for one Ready (non-leader): SaveSnap; [crash point]; Save(hs, ents);
// Sync and MemoryStorage.ApplySnapshot if a snapshot; MemoryStorage.Append; Advance.
func persist(dir string, w *wal.WAL, ms *raft.MemoryStorage, rn *raft.RawNode, rd raft.Ready, killAfterSaveSnap bool) {
	fmt.Printf("  Ready: snapshot %d@%d, hardstate{term %d vote %d commit %d}, entries %s, committed %s\n",
		rd.Snapshot.GetMetadata().GetIndex(), rd.Snapshot.GetMetadata().GetTerm(), rd.HardState.GetTerm(),
		rd.HardState.GetVote(), rd.HardState.GetCommit(), idx(rd.Entries), idx(rd.CommittedEntries))
	if !raft.IsEmptySnap(rd.Snapshot) {
		must(saveSnap(dir, w, rd.Snapshot))
		if killAfterSaveSnap {
			fmt.Println("  SaveSnap done; SIGKILL before Save")
			kill()
		}
	}
	must(w.Save(rd.HardState, rd.Entries))
	if !raft.IsEmptySnap(rd.Snapshot) {
		must(w.Sync())
		must(ms.ApplySnapshot(rd.Snapshot))
	}
	must(ms.Append(rd.Entries))
	rn.Advance(rd)
}

func kill() {
	os.Stdout.Sync()
	syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

func drain(dir string, w *wal.WAL, ms *raft.MemoryStorage, rn *raft.RawNode) {
	for rn.HasReady() {
		persist(dir, w, ms, rn, rn.Ready(), false)
	}
}

func phase(name, dir string) {
	switch name {
	case "init":
		md := pbutil.MustMarshalMessage(&etcdserverpb.Metadata{NodeID: u(1), ClusterID: u(1)})
		w, err := wal.Create(lg, filepath.Join(dir, "wal"), md)
		must(err)
		must(saveSnap(dir, w, &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: u(1), Term: u(1), ConfState: conf}}))
		must(w.Save(&pb.HardState{Term: u(1), Vote: u(2), Commit: u(5)}, ents(2, 12, 1)))
		must(w.Close())
	case "run1":
		w, _, ms := bootstrap(dir)
		rn, err := raft.NewRawNode(cfg(ms))
		must(err)
		drain(dir, w, ms, rn)
		must(rn.Step(&pb.Message{Type: pb.MsgApp.Enum(), From: u(3), To: u(1), Term: u(2), LogTerm: u(1), Index: u(7),
			Entries: ents(8, 10, 2), Commit: u(5)}))
		fmt.Printf("  stepped MsgApp(term 2, prev 7@1, 8..10@2, commit 5): status %v\n", st(rn))
		must(rn.Step(&pb.Message{Type: pb.MsgSnap.Enum(), From: u(2), To: u(1), Term: u(3),
			Snapshot: &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: u(10), Term: u(1), ConfState: conf}}}))
		fmt.Printf("  stepped MsgSnap(term 3, 10@1): status %v\n", st(rn))
		rd := rn.Ready()
		if raft.IsEmptySnap(rd.Snapshot) {
			fmt.Println("  raft did NOT restore the snapshot")
			os.Exit(3)
		}
		persist(dir, w, ms, rn, rd, true)
	case "run2":
		w, _, ms := bootstrap(dir)
		rn, err := raft.NewRawNode(cfg(ms))
		must(err)
		drain(dir, w, ms, rn)
		must(rn.Step(&pb.Message{Type: pb.MsgApp.Enum(), From: u(2), To: u(1), Term: u(3), LogTerm: u(1), Index: u(10),
			Entries: []*pb.Entry{ent(11, 1), ent(12, 1), ent(13, 3)}, Commit: u(13)}))
		fmt.Printf("  stepped MsgApp(term 3, prev 10@1, [11@1 12@1 13@3], commit 13): status %v\n", st(rn))
		persist(dir, w, ms, rn, rn.Ready(), false)
		fmt.Println("  Save done (synced); SIGKILL")
		kill()
	case "run3":
		_, _, ms := bootstrap(dir)
		fi, _ := ms.FirstIndex()
		li, _ := ms.LastIndex()
		fmt.Printf("  MemoryStorage: first %d last %d; raft.RestartNode...\n", fi, li)
		n := raft.RestartNode(cfg(ms))
		hs := n.Status().HardState
		fmt.Printf("  restarted: status {%d %d %d}\n", hs.GetTerm(), hs.GetVote(), hs.GetCommit())
		n.Stop()
	}
}

func st(rn *raft.RawNode) string {
	s := rn.Status()
	return fmt.Sprintf("term %d commit %d", s.HardState.GetTerm(), s.HardState.GetCommit())
}

// storage.SaveSnap writes only the WAL record (storage/storage.go); recoverSnapshot takes the record of
// the highest index (newestSnapshotEntry).
func saveSnap(dir string, w *wal.WAL, s *pb.Snapshot) error {
	return w.SaveSnapshot(&walpb.Snapshot{Index: s.Metadata.Index, Term: s.Metadata.Term, ConfState: s.Metadata.GetConfState()})
}

func newestRecord(ws []*walpb.Snapshot) int {
	idx := 0
	for i, s := range ws {
		if s.GetIndex() >= ws[idx].GetIndex() {
			idx = i
		}
	}
	return idx
}

// What each phase must end with: a clean exit (""), a SIGKILL, or a clean restart with that status.
var expect = []struct{ phase, want string }{
	{"init", ""},
	{"run1", "signal: killed"},
	{"run2", "signal: killed"},
	{"run3", "restarted: status {3 0 13}"},
}

func TestRestartAfterDroppedSnapshotRecord(t *testing.T) {
	if p := os.Getenv("SNAPDROP_PHASE"); p != "" {
		wal.SegmentSizeBytes = 64 * 1024 // keep the preallocated segments small
		phase(p, os.Getenv("SNAPDROP_DIR"))
		return
	}
	dir := t.TempDir()
	for _, e := range expect {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRestartAfterDroppedSnapshotRecord$")
		cmd.Env = append(os.Environ(), "SNAPDROP_PHASE="+e.phase, "SNAPDROP_DIR="+dir)
		out, err := cmd.CombinedOutput()
		t.Logf("== %s (exit: %v)", e.phase, err)
		for _, l := range strings.Split(strings.TrimRight(string(out), "\n"), "\n") {
			if strings.HasPrefix(l, "  ") || strings.HasPrefix(l, "raft") || strings.HasPrefix(l, "panic:") {
				t.Log("  | " + strings.TrimPrefix(l, "  "))
			}
		}
		switch e.want {
		case "":
			if err != nil {
				t.Fatalf("phase %s failed: %v", e.phase, err)
			}
		case "signal: killed":
			if err == nil || err.Error() != e.want {
				t.Fatalf("phase %s: want the child SIGKILLed, got %v", e.phase, err)
			}
		default:
			if err != nil || !strings.Contains(string(out), e.want) {
				t.Fatalf("phase %s: want a clean restart (%q), got %v:\n%s", e.phase, e.want, err, out)
			}
		}
	}
}
