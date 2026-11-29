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

package wal

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

var snapDropConf = &raftpb.ConfState{Voters: []uint64{1}}

func snapAt(i, t uint64) *walpb.Snapshot {
	return &walpb.Snapshot{Index: new(i), Term: new(t), ConfState: snapDropConf}
}

func hsAt(term, commit uint64) *raftpb.HardState {
	return &raftpb.HardState{Term: new(term), Commit: new(commit)}
}

// restartWAL is bootstrap's restart: open the WAL in write mode at the valid snapshot record of the
// highest index and read it out.
func restartWAL(t *testing.T, dir string) (*WAL, *walpb.Snapshot, *raftpb.HardState, []*raftpb.Entry) {
	t.Helper()
	snaps, err := ValidSnapshotEntries(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	start := snaps[0]
	for _, s := range snaps {
		if s.GetIndex() >= start.GetIndex() {
			start = s
		}
	}
	w, err := Open(zaptest.NewLogger(t), dir, start)
	require.NoError(t, err)
	_, st, ents, err := w.ReadAll()
	require.NoError(t, err)
	require.NoError(t, w.RecordSnapshotDrop())
	return w, start, st, ents
}

// records lists the WAL's records in order (type, and the index of a snapshot record or the commit
// of a state or SnapDropType record).
func records(t *testing.T, dir string) [][2]int64 {
	t.Helper()
	names, err := readWALNames(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	rs, _, closer, err := openWALFiles(zaptest.NewLogger(t), dir, names, 0, false)
	require.NoError(t, err)
	defer closer()
	d := NewDecoder(rs...)
	var out [][2]int64
	rec := &walpb.Record{}
	for err = d.Decode(rec); err == nil; err = d.Decode(rec) {
		switch rec.GetType() {
		case SnapshotType:
			var s walpb.Snapshot
			pbutil.MustUnmarshalMessage(&s, rec.Data)
			out = append(out, [2]int64{SnapshotType, int64(s.GetIndex())})
		case StateType:
			out = append(out, [2]int64{rec.GetType(), int64(MustUnmarshalState(rec.Data).GetCommit())})
		case SnapDropType:
			h, err := UnmarshalSnapDrop(rec.Data)
			require.NoError(t, err)
			out = append(out, [2]int64{rec.GetType(), int64(h.GetCommit())})
		case CrcType:
			d.UpdateCRC(rec.GetCrc())
		}
	}
	require.True(t, errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF), err)
	return out
}

func countType(rs [][2]int64, typ int64) int {
	n := 0
	for _, r := range rs {
		if r[0] == typ {
			n++
		}
	}
	return n
}

func validIndexes(t *testing.T, dir string) []uint64 {
	t.Helper()
	snaps, err := ValidSnapshotEntries(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	var is []uint64
	for _, s := range snaps {
		is = append(is, s.GetIndex())
	}
	return is
}

// danglingWAL writes a member's WAL whose last record is a received snapshot's (10@1) that a crash
// kept from its Save: entries 1..12@1, commit 5, then the record (Close stands for the crash: the
// record is synced, as SaveSnapshot syncs it).
func danglingWAL(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	w, err := Create(zaptest.NewLogger(t), dir, nil)
	require.NoError(t, err)
	require.NoError(t, w.Save(hsAt(1, 5), entsOf(1, 1, 12)))
	require.NoError(t, w.SaveSnapshot(snapAt(10, 1)))
	require.NoError(t, w.Close())
	return dir
}

// The restart that drops the record writes one SnapDropType record; a restart with nothing more to
// drop writes none; a later commit above the record's index does not make it valid again, and the
// restart after it reads the log raft had (fork-readall-clearing-panic).
func TestSnapDropIsPermanent(t *testing.T) {
	dir := danglingWAL(t)
	assert.Equal(t, []uint64{0}, validIndexes(t, dir))

	w, start, st, ents := restartWAL(t, dir)
	assert.Equal(t, uint64(0), start.GetIndex())
	assert.Equal(t, uint64(5), st.GetCommit())
	assert.Len(t, ents, 12)
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))

	// a second restart: the record is already dropped, nothing is written
	w, _, _, ents = restartWAL(t, dir)
	assert.Len(t, ents, 12)
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))

	// the leader re-sends 11, 12 and commits 13@3
	w, _, _, _ = restartWAL(t, dir)
	require.NoError(t, w.Save(hsAt(3, 13), []*raftpb.Entry{{Index: new(uint64(13)), Term: new(uint64(3))}}))
	require.NoError(t, w.Close())
	assert.Equal(t, []uint64{0}, validIndexes(t, dir), "the dropped record must not be valid again")

	w, start, st, ents = restartWAL(t, dir)
	defer w.Close()
	assert.Equal(t, uint64(0), start.GetIndex())
	assert.Equal(t, uint64(13), st.GetCommit())
	require.Len(t, ents, 13)
	assert.Equal(t, [2]uint64{13, 3}, entryIDs(ents)[12])
}

// markerOffset returns the offset of the WAL tail's (only file's) SnapDropType record.
func markerOffset(t *testing.T, path string) int64 {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	d := NewDecoder(fileutil.NewFileReader(f))
	rec := &walpb.Record{}
	off := int64(0)
	for err = d.Decode(rec); err == nil; err = d.Decode(rec) {
		if rec.GetType() == SnapDropType {
			return off
		}
		if rec.GetType() == CrcType {
			d.UpdateCRC(rec.GetCrc())
		}
		off = d.LastOffset()
	}
	t.Fatalf("no SnapDropType record: %v", err)
	return 0
}

func onlyWALFile(t *testing.T, dir string) string {
	t.Helper()
	names, err := readWALNames(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	require.Len(t, names, 1)
	return filepath.Join(dir, names[0])
}

// A crash before the SnapDropType record is durable (a power loss loses it: zeros where it was)
// leaves the WAL as the crash before the restart left it: the next restart drops the record again and
// writes the SnapDropType record again.
func TestSnapDropLostIsWrittenAgain(t *testing.T) {
	dir := danglingWAL(t)
	w, _, _, _ := restartWAL(t, dir)
	require.NoError(t, w.Close())
	p := onlyWALFile(t, dir)
	off := markerOffset(t, p)

	f, err := os.OpenFile(p, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.Seek(off, io.SeekStart)
	require.NoError(t, err)
	require.NoError(t, fileutil.ZeroToEnd(f))
	require.NoError(t, f.Close())
	assert.Equal(t, 0, countType(records(t, dir), SnapDropType))

	w, _, st, ents := restartWAL(t, dir)
	assert.Equal(t, uint64(5), st.GetCommit())
	assert.Len(t, ents, 12)
	require.NoError(t, w.Save(hsAt(3, 13), []*raftpb.Entry{{Index: new(uint64(13)), Term: new(uint64(3))}}))
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))
	assert.Equal(t, []uint64{0}, validIndexes(t, dir))
}

// A SnapDropType record torn by a crash (the file ends inside it) is a torn tail as any other: the
// read in write mode fails with io.ErrUnexpectedEOF, Repair cuts it, and the restart after the
// repair drops the record again.
func TestSnapDropTornIsRepairedAndWrittenAgain(t *testing.T) {
	dir := danglingWAL(t)
	w, _, _, _ := restartWAL(t, dir)
	require.NoError(t, w.Close())
	p := onlyWALFile(t, dir)
	off := markerOffset(t, p)
	require.NoError(t, os.Truncate(p, off+12))

	snaps, err := ValidSnapshotEntries(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	w, err = Open(zaptest.NewLogger(t), dir, snaps[len(snaps)-1])
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, w.Close())
	require.True(t, Repair(zaptest.NewLogger(t), dir))

	w, _, st, ents := restartWAL(t, dir)
	assert.Equal(t, uint64(5), st.GetCommit())
	assert.Len(t, ents, 12)
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))
}

// Repeated drops: a second received snapshot (20@3) dropped at a later restart gets its own
// SnapDropType record, and neither record becomes valid when the commit passes them; a snapshot
// record whose Save followed (30@3) is valid as before.
func TestSnapDropRepeated(t *testing.T) {
	dir := danglingWAL(t)
	w, _, _, _ := restartWAL(t, dir)
	require.NoError(t, w.Save(hsAt(3, 13), []*raftpb.Entry{{Index: new(uint64(13)), Term: new(uint64(3))}}))
	require.NoError(t, w.SaveSnapshot(snapAt(20, 3)))
	require.NoError(t, w.Close())

	w, start, st, ents := restartWAL(t, dir)
	assert.Equal(t, uint64(0), start.GetIndex())
	assert.Equal(t, uint64(13), st.GetCommit())
	assert.Len(t, ents, 13)
	require.NoError(t, w.Save(hsAt(3, 25), entsOf(3, 14, 25)))
	require.NoError(t, w.SaveSnapshot(snapAt(30, 3)))
	require.NoError(t, w.Save(hsAt(3, 30), nil))
	require.NoError(t, w.Close())
	assert.Equal(t, 2, countType(records(t, dir), SnapDropType))
	assert.Equal(t, []uint64{0, 30}, validIndexes(t, dir))

	w, start, st, ents = restartWAL(t, dir)
	defer w.Close()
	assert.Equal(t, uint64(30), start.GetIndex())
	assert.Equal(t, uint64(30), st.GetCommit())
	assert.Empty(t, ents)
	assert.Equal(t, 2, countType(records(t, dir), SnapDropType))
}

// The received snapshot discarding a conflicting log (the stale-tail case): its record dropped at a
// restart, then received again, saved again and followed by its Save. ReadAll at it matches the
// dropped record first (it clears the log there), undoes that at the SnapDropType record, and clears
// at the second record, which counts: none of the old log is returned.
func TestSnapDropThenReceivedAgainStillClears(t *testing.T) {
	dir := t.TempDir()
	snap := snapAt(3, 2)
	w, err := Create(zaptest.NewLogger(t), dir, nil)
	require.NoError(t, err)
	require.NoError(t, w.Save(hsAt(1, 2), entsOf(1, 1, 5)))
	require.NoError(t, w.SaveSnapshot(snap))
	require.NoError(t, w.Close())

	w, _, st, ents := restartWAL(t, dir)
	assert.Equal(t, uint64(2), st.GetCommit())
	assert.Len(t, ents, 5)
	require.NoError(t, w.SaveSnapshot(snap))
	require.NoError(t, w.Save(hsAt(2, 3), nil))
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))

	w, start, st, ents := restartWAL(t, dir)
	defer w.Close()
	assert.Equal(t, uint64(3), start.GetIndex())
	assert.Equal(t, uint64(3), st.GetCommit())
	assert.Empty(t, entryIDs(ents))
}

// A dropped record whose snapshot the member later takes itself (its own applied log at 10, after the
// commit reached 13): the restart at it reads the log raft had, 11..13, not the log cleared at the
// dropped copy.
func TestSnapDropThenOwnSnapshotAtSameIndex(t *testing.T) {
	dir := danglingWAL(t)
	w, _, _, _ := restartWAL(t, dir)
	require.NoError(t, w.Save(hsAt(3, 13), []*raftpb.Entry{{Index: new(uint64(13)), Term: new(uint64(3))}}))
	require.NoError(t, w.SaveSnapshot(snapAt(10, 1)))
	require.NoError(t, w.Close())
	assert.Equal(t, []uint64{0, 10}, validIndexes(t, dir))

	w, start, st, ents := restartWAL(t, dir)
	defer w.Close()
	assert.Equal(t, uint64(10), start.GetIndex())
	assert.Equal(t, uint64(13), st.GetCommit())
	assert.Equal(t, [][2]uint64{{11, 1}, {12, 1}, {13, 3}}, entryIDs(ents))
}

// ReadAll alone writes nothing: opening at a record above the last commit reads it as before (the
// entries before it cleared), and a restart's read without RecordSnapshotDrop leaves the WAL as it
// was. Once a restart recorded the drop, opening at the dropped record finds no snapshot: the
// entries read are those of the log without it.
func TestOpenAtDroppedRecord(t *testing.T) {
	dir := danglingWAL(t)
	before := records(t, dir)
	w, err := Open(zaptest.NewLogger(t), dir, snapAt(10, 1))
	require.NoError(t, err)
	_, _, ents, err := w.ReadAll()
	require.NoError(t, err)
	assert.Empty(t, entryIDs(ents))
	require.NoError(t, w.Close())
	w, err = Open(zaptest.NewLogger(t), dir, snapAt(0, 0))
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	require.NoError(t, w.Close())
	assert.Equal(t, before, records(t, dir))

	w, _, _, _ = restartWAL(t, dir)
	require.NoError(t, w.Close())
	w, err = Open(zaptest.NewLogger(t), dir, snapAt(10, 1))
	require.NoError(t, err)
	_, _, ents, err = w.ReadAll()
	require.ErrorIs(t, err, ErrSnapshotNotFound)
	assert.Equal(t, [][2]uint64{{11, 1}, {12, 1}}, entryIDs(ents), "the log without the record")
	require.NoError(t, w.Close())
}

// A SnapDropType record outlives the segment of the record it drops (a purge removes the oldest
// segments first, and the drop record is never in an earlier segment than the records it drops): the
// WAL from the later segments reads as before.
func TestSnapDropAfterPurge(t *testing.T) {
	defer func(old int64) { SegmentSizeBytes = old }(SegmentSizeBytes)
	SegmentSizeBytes = 4 * 1024
	// the record of the dropped snapshot ends the first segment (its SaveSnapshot cuts)
	dir := t.TempDir()
	w, err := Create(zaptest.NewLogger(t), dir, nil)
	require.NoError(t, err)
	big := entsOf(1, 1, 12)
	for _, e := range big {
		e.Data = make([]byte, 512)
	}
	require.NoError(t, w.Save(hsAt(1, 5), big))
	require.NoError(t, w.SaveSnapshot(snapAt(10, 1)))
	require.NoError(t, w.Close())
	w, _, _, _ = restartWAL(t, dir)
	for i := uint64(13); i < 200; i++ {
		require.NoError(t, w.Save(hsAt(3, i), []*raftpb.Entry{{Index: new(i), Term: new(uint64(3)), Data: make([]byte, 64)}}))
	}
	require.NoError(t, w.SaveSnapshot(snapAt(150, 3)))
	require.NoError(t, w.Save(hsAt(3, 199), nil))
	require.NoError(t, w.Close())

	names, err := readWALNames(zaptest.NewLogger(t), dir)
	require.NoError(t, err)
	require.Greater(t, len(names), 2)
	// the dropped record is in the first segment, its SnapDropType record in the second
	rs := records(t, dir)
	assert.Equal(t, 1, countType(rs, SnapDropType))
	require.NoError(t, os.Remove(filepath.Join(dir, names[0])))
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))
	assert.Zero(t, countType(records(t, dir), SnapshotType)-1, "only the record 150 is left")
	assert.Equal(t, []uint64{150}, validIndexes(t, dir))

	w, start, st, ents := restartWAL(t, dir)
	defer w.Close()
	assert.Equal(t, uint64(150), start.GetIndex())
	assert.Equal(t, uint64(199), st.GetCommit())
	assert.Len(t, ents, 49)
}

// RecordSnapshotDrop writes nothing once anything was written after the ReadAll whose read decided
// the drop: a later record can make the snapshot record valid (review F1: ReadAll, then a received
// snapshot at 12 and its Save, then RecordSnapshotDrop wrote a SnapDropType record of commit 5,
// which dropped the valid record 12 for good).
func TestRecordSnapshotDropAfterWriteWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, w *WAL)
		valid []uint64
	}{
		{"SaveSnapshot and Save", func(t *testing.T, w *WAL) {
			require.NoError(t, w.SaveSnapshot(snapAt(12, 1)))
			require.NoError(t, w.Save(hsAt(1, 12), nil))
		}, []uint64{0, 10, 12}},
		{"SaveSnapshot", func(t *testing.T, w *WAL) {
			require.NoError(t, w.SaveSnapshot(snapAt(3, 1)))
		}, []uint64{0, 3}},
		{"Save", func(t *testing.T, w *WAL) {
			require.NoError(t, w.Save(hsAt(3, 11), nil))
		}, []uint64{0, 10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := danglingWAL(t)
			w, err := Open(zaptest.NewLogger(t), dir, snapAt(0, 0))
			require.NoError(t, err)
			_, _, _, err = w.ReadAll()
			require.NoError(t, err)
			tc.write(t, w)
			require.NoError(t, w.RecordSnapshotDrop())
			require.NoError(t, w.Close())
			assert.Equal(t, 0, countType(records(t, dir), SnapDropType))
			assert.Equal(t, tc.valid, validIndexes(t, dir))
		})
	}
}

// RecordSnapshotDrop with nothing to drop, or called twice, writes nothing more.
func TestRecordSnapshotDropOnce(t *testing.T) {
	dir := danglingWAL(t)
	w, _, _, _ := restartWAL(t, dir)
	require.NoError(t, w.RecordSnapshotDrop())
	require.NoError(t, w.Close())
	assert.Equal(t, 1, countType(records(t, dir), SnapDropType))
}
