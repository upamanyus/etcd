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

package etcdserver

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// Differential tests of walmetadata.go against protobuf-go: marshal must produce proto.Marshal's bytes, and
// unmarshal must accept exactly what proto.Unmarshal accepts, with the same NodeID and ClusterID.

type metaOutcome struct {
	ok                bool
	nodeID, clusterID uint64
}

func protoUnmarshalMeta(b []byte) metaOutcome {
	var m etcdserverpb.Metadata
	if err := proto.Unmarshal(b, &m); err != nil {
		return metaOutcome{}
	}
	return metaOutcome{ok: true, nodeID: m.GetNodeID(), clusterID: m.GetClusterID()}
}

func codecUnmarshalMeta(b []byte) (out metaOutcome) {
	defer func() {
		if recover() != nil {
			out = metaOutcome{}
		}
	}()
	id, cid := unmarshalWALMetadata(b)
	return metaOutcome{ok: true, nodeID: id, clusterID: cid}
}

func checkUnmarshal(t *testing.T, what string, b []byte) bool {
	t.Helper()
	want, got := protoUnmarshalMeta(b), codecUnmarshalMeta(b)
	if want != got {
		if len(b) > 64 {
			t.Errorf("%s: input of %d bytes (% x ...): proto.Unmarshal %+v, unmarshalWALMetadata %+v",
				what, len(b), b[:64], want, got)
		} else {
			t.Errorf("%s: input % x: proto.Unmarshal %+v, unmarshalWALMetadata %+v", what, b, want, got)
		}
		return false
	}
	return want.ok
}

// interesting uint64 values: zero, each varint length boundary, the maximum
func metaValues() []uint64 {
	vs := []uint64{0, 1, math.MaxUint64, math.MaxUint64 - 1, math.MaxInt64, math.MaxInt64 + 1}
	for k := 1; k < 10; k++ {
		vs = append(vs, 1<<(7*k)-1, 1<<(7*k))
	}
	return vs
}

func randValue(r *rand.Rand) uint64 {
	switch r.Intn(4) {
	case 0:
		vs := metaValues()
		return vs[r.Intn(len(vs))]
	case 1:
		return uint64(r.Intn(1000))
	default:
		return r.Uint64() >> uint(r.Intn(64))
	}
}

func TestWALMetadataMarshal(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	vs := metaValues()
	check := func(id, cid uint64) {
		want, err := proto.Marshal(&etcdserverpb.Metadata{NodeID: &id, ClusterID: &cid})
		if err != nil {
			t.Fatal(err)
		}
		if got := marshalWALMetadata(id, cid); !bytes.Equal(got, want) {
			t.Fatalf("marshalWALMetadata(%d, %d) = % x, proto.Marshal = % x", id, cid, got, want)
		}
		if out := codecUnmarshalMeta(want); !out.ok || out.nodeID != id || out.clusterID != cid {
			t.Fatalf("unmarshalWALMetadata(marshal(%d, %d)) = %+v", id, cid, out)
		}
	}
	for _, id := range vs {
		for _, cid := range vs {
			check(id, cid)
		}
	}
	for k := 0; k < 100000; k++ {
		check(randValue(r), randValue(r))
	}
}

// --- adversarial inputs: a random wire-format generator, then mutations of what it produces

// varint encodes v, sometimes non-minimally (padded with continuation bytes, up to 10 bytes in all), sometimes as
// an overlong or overflowing 10-byte varint.
func varint(r *rand.Rand, v uint64) []byte {
	b := protowire.AppendVarint(nil, v)
	switch r.Intn(12) {
	case 0, 1: // non-minimal: pad to between len(b)+1 and 10 bytes
		if len(b) < 10 {
			pad := 1 + r.Intn(10-len(b))
			b[len(b)-1] |= 0x80
			for p := 0; p < pad-1; p++ {
				b = append(b, 0x80)
			}
			b = append(b, 0x00)
		}
	case 2: // ten bytes whose last byte is 0, 1, 2 or more
		b = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, byte(r.Intn(4))}
	case 3: // eleven bytes
		b = append(bytes.Repeat([]byte{0x80}, 10), 0x00)
	}
	return b
}

func fieldNumber(r *rand.Rand) uint64 {
	nums := []uint64{0, 1, 2, 3, 15, 16, 2047, 2048, 19000, 19999, 1<<29 - 1, 1 << 29, 1<<31 - 1, 1 << 31,
		1<<32 - 1, 1 << 32, 1<<61 - 1}
	if r.Intn(3) == 0 {
		return nums[r.Intn(len(nums))]
	}
	return uint64(1 + r.Intn(4))
}

func tag(r *rand.Rand, num, wt uint64) []byte {
	return varint(r, num<<3|wt)
}

// field appends a random field; depth bounds the group nesting the generator itself produces.
func field(r *rand.Rand, b []byte, depth int) []byte {
	num := fieldNumber(r)
	wt := uint64(r.Intn(8))
	if r.Intn(3) == 0 { // favour the known fields with the right wire type
		num, wt = uint64(1+r.Intn(2)), 0
	}
	b = append(b, tag(r, num, wt)...)
	switch wt {
	case 0:
		b = append(b, varint(r, randValue(r))...)
	case 1:
		b = append(b, make([]byte, 8-r.Intn(2)*r.Intn(9))...)
	case 5:
		b = append(b, make([]byte, 4-r.Intn(2)*r.Intn(5))...)
	case 2:
		body := make([]byte, r.Intn(8))
		r.Read(body)
		l := uint64(len(body))
		switch r.Intn(6) {
		case 0:
			l++
		case 1:
			l = randValue(r)
		}
		b = append(b, varint(r, l)...)
		b = append(b, body...)
	case 3:
		if depth > 0 {
			for k := r.Intn(4); k > 0; k-- {
				b = field(r, b, depth-1)
			}
		}
		endNum := num
		switch r.Intn(8) {
		case 0:
			endNum = fieldNumber(r)
		case 1: // leave it unterminated
			return b
		}
		b = append(b, tag(r, endNum, 4)...)
	case 4, 6, 7:
		// nothing: the tag alone (an end group, or a reserved wire type)
	}
	return b
}

func message(r *rand.Rand) []byte {
	var b []byte
	for k := r.Intn(6); k > 0; k-- {
		b = field(r, b, 3)
	}
	return b
}

func TestWALMetadataUnmarshalDifferential(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	accepted, rejected := 0, 0
	for k := 0; k < 300000 && !t.Failed(); k++ {
		b := message(r)
		switch r.Intn(4) {
		case 0: // truncate
			if len(b) > 0 {
				b = b[:r.Intn(len(b))]
			}
		case 1: // flip a byte
			if len(b) > 0 {
				b[r.Intn(len(b))] ^= byte(1 + r.Intn(255))
			}
		}
		if checkUnmarshal(t, fmt.Sprintf("generated input %d", k), b) {
			accepted++
		} else {
			rejected++
		}
	}
	for k := 0; k < 200000 && !t.Failed(); k++ {
		b := make([]byte, r.Intn(24))
		r.Read(b)
		if checkUnmarshal(t, fmt.Sprintf("random input %d", k), b) {
			accepted++
		} else {
			rejected++
		}
	}
	t.Logf("%d inputs accepted, %d rejected, the same by both", accepted, rejected)
	if accepted == 0 || rejected == 0 {
		t.Errorf("the inputs should include both accepted and rejected ones")
	}
}

func TestWALMetadataUnmarshalCases(t *testing.T) {
	group := func(num uint64, inner []byte) []byte {
		b := protowire.AppendTag(nil, protowire.Number(num), protowire.StartGroupType)
		b = append(b, inner...)
		return protowire.AppendTag(b, protowire.Number(num), protowire.EndGroupType)
	}
	nested := func(levels int) []byte {
		var b []byte
		for k := 0; k < levels; k++ {
			b = group(7, b)
		}
		return b
	}
	cases := []struct {
		name string
		b    []byte
		ok   bool
	}{
		{"empty", nil, true},
		{"both fields", marshalWALMetadata(5, 6), true},
		{"last field wins", append(marshalWALMetadata(5, 6), marshalWALMetadata(7, 8)...), true},
		{"field 1 as bytes is unknown", []byte{0x0a, 0x01, 0xff}, true},
		{"field 2 as fixed64 is unknown", []byte{0x11, 1, 2, 3, 4, 5, 6, 7, 8}, true},
		{"field number 0", []byte{0x00}, false},
		{"largest field number", protowire.AppendVarint(protowire.AppendTag(nil, 1<<29-1, 0), 1), true},
		{"field number 2^29 at top", protowire.AppendVarint(protowire.AppendVarint(nil, (1<<29)<<3), 1), false},
		{"field number 2^29 in a group", group(9, protowire.AppendVarint(protowire.AppendVarint(nil, (1<<29)<<3), 1)), true},
		{"field number 2^31-1 in a group", group(9, protowire.AppendVarint(protowire.AppendVarint(nil, (1<<31-1)<<3), 1)), true},
		{"field number 2^31 in a group", group(9, protowire.AppendVarint(protowire.AppendVarint(nil, (1<<31)<<3), 1)), false},
		{"end group at top", []byte{0x0c}, false},
		{"mismatched end group", []byte{0x1b, 0x24}, false},
		{"unterminated group", []byte{0x1b}, false},
		{"wire type 6", []byte{0x0e}, false},
		{"wire type 7", []byte{0x0f}, false},
		{"truncated varint", []byte{0x08, 0x80}, false},
		{"ten-byte varint, last byte 1", []byte{0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, true},
		{"ten-byte varint, last byte 2", []byte{0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, false},
		{"non-minimal tag", []byte{0x88, 0x00, 0x05}, true},
		{"bytes longer than the input", []byte{0x1a, 0x05, 0x00}, false},
		{"truncated fixed32", []byte{0x1d, 1, 2, 3}, false},
		{"groups nested 10001 deep", nested(10001), true},
		{"groups nested 10002 deep", nested(10002), false},
	}
	for _, c := range cases {
		if ok := checkUnmarshal(t, c.name, c.b); ok != c.ok && !t.Failed() {
			t.Errorf("%s: both accepted=%v, expected %v", c.name, ok, c.ok)
		}
	}
}
