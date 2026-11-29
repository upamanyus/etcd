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
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
)

// cutWrite is what snoopWriter saw at one write to the tail: where the write
// started and how large the file was just before it.
type cutWrite struct {
	off, size int64
	n         int
}

// snoopWriter forwards writes to the tail file, recording each one.
type snoopWriter struct {
	f      *os.File
	writes []cutWrite
}

func (s *snoopWriter) Write(p []byte) (int, error) {
	off, err := s.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	fi, err := s.f.Stat()
	if err != nil {
		return 0, err
	}
	s.writes = append(s.writes, cutWrite{off: off, size: fi.Size(), n: len(p)})
	return s.f.Write(p)
}

// TestCutTruncatesAfterFlush checks that cut writes every byte of the frames
// the encoder still buffers before it truncates the old tail. A Save of a
// large entry leaves the entry's frame in two parts: the page-aligned part the
// page writer has written and the rest it buffers. If cut truncated at the
// written offset first, the file would hold the frame's first part followed by
// the truncate's zeros until the flush after it; a power loss in between can
// leave that torn frame on disk. Every write of the old tail's frames must
// therefore land in the file as preallocated, before any truncate shrinks it,
// and the old tail must end, after the cut, exactly at the end of its last
// frame, which reads back.
func TestCutTruncatesAfterFlush(t *testing.T) {
	p := t.TempDir()

	restoreLater := SegmentSizeBytes
	defer func() { SegmentSizeBytes = restoreLater }()
	const prealloc = 1024 * 1024
	SegmentSizeBytes = prealloc // Create preallocates the first segment to this size

	w, err := Create(zaptest.NewLogger(t), p, []byte("metadata"))
	require.NoError(t, err)

	// Write through snoopWriter from here on (the encoder's buffer is empty
	// after Create's sync).
	require.NoError(t, w.encoder.flush())
	start, err := w.tail().Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	snoop := &snoopWriter{f: w.tail().File}
	w.encoder = newEncoder(snoop, w.encoder.crc.Sum32(), int(start))

	// The next Save cuts: its entry's frame passes the page writer's
	// watermark, so part of it is written and the rest buffered.
	SegmentSizeBytes = 64 * 1024
	data := make([]byte, 300*1024)
	for i := range data {
		data[i] = byte(i%251) + 1
	}
	st := &raftpb.HardState{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1))}
	ents := []*raftpb.Entry{{Index: new(uint64(1)), Term: new(uint64(1)), Data: data}}
	require.NoError(t, w.Save(st, ents))

	names, err := readWALNames(zaptest.NewLogger(t), p)
	require.NoError(t, err)
	require.Lenf(t, names, 2, "the Save did not cut: %v", names)

	require.GreaterOrEqual(t, len(snoop.writes), 2, "the entry's frame was not split: %v", snoop.writes)
	end := start
	for i, wr := range snoop.writes {
		require.Equalf(t, int64(prealloc), wr.size,
			"write %d (%d bytes at %d) came after the tail was truncated to %d: the frame it completes was torn on disk until then",
			i, wr.n, wr.off, wr.size)
		end = wr.off + int64(wr.n)
	}
	require.NoError(t, w.Close())

	fi, err := os.Stat(filepath.Join(p, names[0]))
	require.NoError(t, err)
	require.Equal(t, end, fi.Size(), "the old tail does not end at its last frame")

	nw, err := Open(zaptest.NewLogger(t), p, &walpb.Snapshot{Index: new(uint64(0)), Term: new(uint64(0))})
	require.NoError(t, err)
	defer nw.Close()
	_, gotSt, gotEnts, err := nw.ReadAll()
	require.NoError(t, err)
	require.Equal(t, st.GetCommit(), gotSt.GetCommit())
	require.Len(t, gotEnts, 1)
	require.Equal(t, data, gotEnts[0].GetData())
}
