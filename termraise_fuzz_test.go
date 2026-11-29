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
	"math/rand"
	"os"
	"strconv"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Randomized crash/restart test: each Ready is written entries-first, then
// HardState, then messages are sent. A crash may hit after the entries (HardState
// lost) or after the HardState (messages lost). Checks election safety and
// agreement of committed entries; any panic fails.
func TestTermRaiseCrashFuzz(t *testing.T) {
	iters := 300
	if v := os.Getenv("FUZZ_ITERS"); v != "" {
		iters, _ = strconv.Atoi(v)
	}
	for seed := 0; seed < iters; seed++ {
		for _, prevote := range []bool{false, true} {
			for _, n := range []int{3, 5} {
				runTermRaiseFuzz(t, int64(seed), n, prevote)
			}
		}
	}
	t.Logf("stats %+v", fzStats)
}

var fzStats struct{ leaders, commits, crashes, raised, maxTerm, forgotAck, forgotAny int }

type fz struct {
	rn *RawNode
	s  *MemoryStorage
}

func runTermRaiseFuzz(t *testing.T, seed int64, n int, prevote bool) {
	rng := rand.New(rand.NewSource(seed))
	ids := []uint64{}
	for i := 1; i <= n; i++ {
		ids = append(ids, uint64(i))
	}
	cfg := func(id uint64, s *MemoryStorage) *Config {
		c := newTestConfig(id, 10, 1, s)
		c.PreVote = prevote
		c.CheckQuorum = rng.Intn(2) == 0
		c.Logger = discardLoggerFz{}
		if rng.Intn(2) == 0 {
			c.MaxSizePerMsg = 1
		}
		return c
	}
	ns := map[uint64]*fz{}
	for _, id := range ids {
		s := newTestMemoryStorage(withPeers(ids...))
		rn, err := NewRawNode(cfg(id, s))
		if err != nil {
			t.Fatal(err)
		}
		ns[id] = &fz{rn, s}
	}
	var net []*pb.Message
	leaders := map[uint64]uint64{}
	committed := map[uint64]string{}
	votes := map[[2]uint64]uint64{} // (voter, term) -> candidate (grants sent)
	fail := func(f string, a ...any) {
		t.Fatalf("seed %d n %d prevote %v: %s", seed, n, prevote, fmt.Sprintf(f, a...))
	}
	defer func() {
		if r := recover(); r != nil {
			fail("panic: %v", r)
		}
	}()
	ackTerm := map[uint64]uint64{}
	sentTerm := map[uint64]uint64{}
	restart := func(id uint64) {
		rn, err := NewRawNode(cfg(id, ns[id].s))
		if err != nil {
			t.Fatal(err)
		}
		ns[id].rn = rn
		fzStats.crashes++
		if rn.raft.Term < ackTerm[id] {
			fzStats.forgotAck++
		}
		if rn.raft.Term < sentTerm[id] {
			fzStats.forgotAny++
		}
		if hs, _, _ := ns[id].s.InitialState(); rn.raft.Term > hs.GetTerm() {
			fzStats.raised++
		}
	}
	checkLeaders := func() {
		for _, id := range ids {
			st := ns[id].rn.raft
			if st.state == StateLeader {
				if l, ok := leaders[st.Term]; ok && l != id {
					fail("two leaders at term %d: %d and %d", st.Term, l, id)
				}
				if _, ok := leaders[st.Term]; !ok {
					fzStats.leaders++
					if int(st.Term) > fzStats.maxTerm {
						fzStats.maxTerm = int(st.Term)
					}
				}
				leaders[st.Term] = id
			}
		}
	}
	for step := 0; step < 2500; step++ {
		id := ids[rng.Intn(n)]
		nd := ns[id]
		switch r := rng.Intn(100); {
		case r < 25:
			nd.rn.Tick()
		case r < 30:
			_ = nd.rn.Propose([]byte(fmt.Sprintf("p%d-%d", seed, step)))
		case r < 70:
			if len(net) == 0 {
				continue
			}
			i := rng.Intn(len(net))
			m := net[i]
			if rng.Intn(4) != 0 { // remove; else keep (duplicate later)
				net = append(net[:i], net[i+1:]...)
			}
			_ = ns[m.GetTo()].rn.Step(m)
		case r < 75:
			if len(net) > 0 {
				i := rng.Intn(len(net))
				net = append(net[:i], net[i+1:]...)
			}
		default:
			if !nd.rn.HasReady() {
				continue
			}
			rd := nd.rn.Ready()
			crash := rng.Intn(8)
			if err := nd.s.Append(rd.Entries); err != nil {
				fail("append: %v", err)
			}
			if crash == 0 {
				restart(id)
				continue
			}
			if !IsEmptyHardState(rd.HardState) {
				if err := nd.s.SetHardState(rd.HardState); err != nil {
					fail("%v", err)
				}
			}
			if crash == 1 {
				restart(id)
				continue
			}
			for _, m := range rd.Messages {
				if (m.GetType() == pb.MsgVoteResp) && !m.GetReject() {
					k := [2]uint64{m.GetFrom(), m.GetTerm()}
					if c, ok := votes[k]; ok && c != m.GetTo() {
						fail("node %d granted votes at term %d to %d and %d", m.GetFrom(), m.GetTerm(), c, m.GetTo())
					}
					votes[k] = m.GetTo()
				}
				// durable term must cover every vote grant sent
				if m.GetType() == pb.MsgVoteResp && !m.GetReject() {
					hs, _, _ := nd.s.InitialState()
					if hs.GetTerm() < m.GetTerm() || hs.GetVote() != m.GetTo() && hs.GetTerm() == m.GetTerm() {
						fail("vote grant %v sent with durable hs %v", m, hs)
					}
				}
			}
			for _, m := range rd.Messages {
				if m.GetTerm() > sentTerm[id] && m.GetType() != pb.MsgPreVote && m.GetType() != pb.MsgPreVoteResp {
					sentTerm[id] = m.GetTerm()
				}
				if m.GetType() == pb.MsgAppResp && !m.GetReject() && m.GetTerm() > ackTerm[id] {
					ackTerm[id] = m.GetTerm()
				}
			}
			net = append(net, rd.Messages...)
			for _, e := range rd.CommittedEntries {
				v := fmt.Sprintf("%d/%x", e.GetTerm(), e.GetData())
				if c, ok := committed[e.GetIndex()]; ok && c != v {
					fail("index %d committed as %s and %s", e.GetIndex(), c, v)
				}
				if _, ok := committed[e.GetIndex()]; !ok {
					fzStats.commits++
				}
				committed[e.GetIndex()] = v
			}
			nd.rn.Advance(rd)
		}
		checkLeaders()
	}
}

type discardLoggerFz struct{}

func (discardLoggerFz) Debug(v ...interface{})                   {}
func (discardLoggerFz) Debugf(format string, v ...interface{})   {}
func (discardLoggerFz) Error(v ...interface{})                   {}
func (discardLoggerFz) Errorf(format string, v ...interface{})   {}
func (discardLoggerFz) Info(v ...interface{})                    {}
func (discardLoggerFz) Infof(format string, v ...interface{})    {}
func (discardLoggerFz) Warning(v ...interface{})                 {}
func (discardLoggerFz) Warningf(format string, v ...interface{}) {}
func (discardLoggerFz) Fatal(v ...interface{})                   { panic(fmt.Sprint(v...)) }
func (discardLoggerFz) Fatalf(format string, v ...interface{})   { panic(fmt.Sprintf(format, v...)) }
func (discardLoggerFz) Panic(v ...interface{})                   { panic(fmt.Sprint(v...)) }
func (discardLoggerFz) Panicf(format string, v ...interface{})   { panic(fmt.Sprintf(format, v...)) }
