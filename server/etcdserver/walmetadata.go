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

// A hand-written codec for the WAL's metadata record, etcdserverpb.Metadata (proto2: optional uint64 NodeID = 1,
// optional uint64 ClusterID = 2), in place of pbutil.MustMarshalMessage / MustUnmarshalMessage, whose protobuf-go
// implementation (reflection, unsafe pointers) cannot be translated for verification. It produces exactly the bytes
// proto.Marshal produces for a Metadata with both fields set, and accepts exactly the inputs proto.Unmarshal accepts,
// with the same result (protobuf-go v1.36.12: internal/impl unmarshalPointerEager and encoding/protowire): any other
// input panics, as MustUnmarshalMessage does. walmetadata_test.go checks both against protobuf-go.

const (
	// protowire.MaxValidNumber: the largest field number the message decoder accepts.
	walMetaMaxFieldNumber uint64 = 1<<29 - 1
	// math.MaxInt32: inside a group, protowire.ConsumeTag accepts any field number from 1 to this.
	walMetaMaxGroupFieldNumber uint64 = 1<<31 - 1
	// protowire.DefaultRecursionLimit + 1: protowire skips at most this many nested unknown groups.
	walMetaMaxGroupDepth uint64 = 10001
)

// walMetaAppendVarint appends v as a minimal varint (protowire.AppendVarint).
func walMetaAppendVarint(b []byte, v uint64) []byte {
	x := v
	for x >= 0x80 {
		b = append(b, byte(x&0x7f)|0x80)
		x = x >> 7
	}
	return append(b, byte(x))
}

// marshalWALMetadata is proto.Marshal of etcdserverpb.Metadata{NodeID: &nodeID, ClusterID: &clusterID}.
func marshalWALMetadata(nodeID uint64, clusterID uint64) []byte {
	b := make([]byte, 0, 22)
	b = append(b, 0x08) // field 1, varint
	b = walMetaAppendVarint(b, nodeID)
	b = append(b, 0x10) // field 2, varint
	b = walMetaAppendVarint(b, clusterID)
	return b
}

// walMetaReadVarint reads the varint at b[i:] (protowire.ConsumeVarint): at most 10 bytes, the tenth at most 1. It
// returns the value and the index after it, and panics if the varint is truncated or overflows.
func walMetaReadVarint(b []byte, i uint64) (uint64, uint64) {
	n := uint64(len(b))
	var v uint64 = 0
	var k uint64 = 0
	for {
		if i+k >= n {
			panic("walmetadata: truncated varint")
		}
		c := uint64(b[i+k])
		if k == 9 {
			if c >= 2 {
				panic("walmetadata: varint overflow")
			}
			return v | c<<63, i + 10
		}
		v = v | (c&0x7f)<<(7*k)
		if c < 0x80 {
			return v, i + k + 1
		}
		k = k + 1
	}
}

// walMetaSkipFixed skips size bytes at b[i:], panicking if fewer remain.
func walMetaSkipFixed(b []byte, i uint64, size uint64) uint64 {
	if size > uint64(len(b))-i {
		panic("walmetadata: truncated fixed-size value")
	}
	return i + size
}

// unmarshalWALMetadata is proto.Unmarshal into an etcdserverpb.Metadata, returning GetNodeID() and GetClusterID().
// It panics on every input proto.Unmarshal rejects.
func unmarshalWALMetadata(b []byte) (uint64, uint64) {
	n := uint64(len(b))
	var nodeID uint64 = 0
	var clusterID uint64 = 0
	// the field numbers of the unknown groups being skipped, innermost last
	var groups []uint64
	var i uint64 = 0
	for i < n || len(groups) > 0 {
		if i >= n {
			panic("walmetadata: truncated group")
		}
		tag, next := walMetaReadVarint(b, i)
		i = next
		num := tag >> 3
		wt := tag & 7
		if len(groups) == 0 {
			// a field of the message (unmarshalPointerEager)
			if num < 1 || num > walMetaMaxFieldNumber {
				panic("walmetadata: invalid field number")
			}
			if wt == 4 {
				panic("walmetadata: unexpected end group")
			}
			if (num == 1 || num == 2) && wt == 0 {
				v, after := walMetaReadVarint(b, i)
				i = after
				if num == 1 {
					nodeID = v
				} else {
					clusterID = v
				}
				continue
			}
		} else {
			// a field inside an unknown group (protowire.ConsumeTag)
			if num < 1 || num > walMetaMaxGroupFieldNumber {
				panic("walmetadata: invalid field number in group")
			}
			if wt == 4 {
				if num != groups[len(groups)-1] {
					panic("walmetadata: mismatched end group")
				}
				groups = groups[:len(groups)-1]
				continue
			}
		}
		// skip the value of an unknown field, or of a field inside a group (protowire.ConsumeFieldValue)
		if wt == 0 {
			_, after := walMetaReadVarint(b, i)
			i = after
		} else if wt == 1 {
			i = walMetaSkipFixed(b, i, 8)
		} else if wt == 2 {
			m, after := walMetaReadVarint(b, i)
			i = after
			if m > n-i {
				panic("walmetadata: truncated bytes")
			}
			i = i + m
		} else if wt == 3 {
			if uint64(len(groups)) >= walMetaMaxGroupDepth {
				panic("walmetadata: groups nested too deeply")
			}
			groups = append(groups, num)
		} else if wt == 5 {
			i = walMetaSkipFixed(b, i, 4)
		} else {
			// wire types 6 and 7 (4 is handled above)
			panic("walmetadata: reserved wire type")
		}
	}
	return nodeID, clusterID
}
