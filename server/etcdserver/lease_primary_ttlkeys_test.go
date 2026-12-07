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
	"math"
	"testing"
)

// TestLeaseTTLKeyFits checks leaseTimeToLiveAsPrimary's size guard: a key fits
// while the keys' lengths plus 16 bytes each stay at most leaseTTLKeysMaxBytes,
// including at the bound and with key lengths that would overflow a sum.
func TestLeaseTTLKeyFits(t *testing.T) {
	const m = leaseTTLKeysMaxBytes
	cases := []struct {
		n, l int
		want bool
	}{
		{0, 0, true},
		{0, 1024, true},
		{0, m - 16, true},
		{0, m - 15, false},
		{m - 16, 0, true},
		{m - 16, 1, false},
		{m - 15, 0, false},
		{m, 0, false},
		{100, m - 116, true},
		{100, m - 115, false},
		{0, math.MaxInt, false},
		{m, math.MaxInt, false},
	}
	for _, c := range cases {
		if got := leaseTTLKeyFits(c.n, c.l); got != c.want {
			t.Errorf("leaseTTLKeyFits(%d, %d) = %v, want %v", c.n, c.l, got, c.want)
		}
	}
}

// TestLeaseTTLKeysGuardRejects runs leaseTimeToLiveAsPrimary's keys loop over
// key lengths whose total passes the bound: the guard stops it at the first key
// that does not fit, and the count never passes the bound.
func TestLeaseTTLKeysGuardRejects(t *testing.T) {
	lens := []int{1 << 39, 1 << 38, 1 << 38, 1 << 20}
	n, stopped := 0, -1
	for i, l := range lens {
		if !leaseTTLKeyFits(n, l) {
			stopped = i
			break
		}
		n += l + 16
		if n > leaseTTLKeysMaxBytes {
			t.Fatalf("count %d passed the bound after key %d", n, i)
		}
	}
	if stopped != 2 {
		t.Fatalf("the guard stopped at key %d, want 2", stopped)
	}
}
