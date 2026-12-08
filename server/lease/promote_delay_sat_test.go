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

package lease

import (
	"math"
	"math/big"
	"testing"
	"time"
)

// truncDelay is time.Second*e/t - gap truncated toward zero, exactly, and
// whether it is an int64.
func truncDelay(e, t int, gap time.Duration) (int64, bool) {
	x := new(big.Rat).SetFrac(new(big.Int).Mul(big.NewInt(int64(time.Second)), big.NewInt(int64(e))), big.NewInt(int64(t)))
	x.Sub(x, new(big.Rat).SetInt64(int64(gap)))
	q := new(big.Int).Quo(x.Num(), x.Denom())
	return q.Int64(), q.IsInt64()
}

// TestPromoteDelayNoWrap: past about 6.9*10^12 leases in one window at the
// default rate (time.Second*expires/target beyond the int64 range), or with a
// gap that pushes the delay past it, promoteDelay must not wrap: it returns
// math.MaxInt64 where the exact delay exceeds the int64 range, and never less
// than the exact delay where it fits.
func TestPromoteDelayNoWrap(t *testing.T) {
	const maxInt = int(^uint(0) >> 1)
	maxQ := maxInt / int(time.Second) // 9223372036: the largest e/t with time.Second*(e/t) an int64
	cases := []struct {
		e, t int
		gap  time.Duration
	}{
		{6_917_529_028_000, 750, 0},          // e/t = 9223372037: 6.9*10^12 leases at the default rate
		{7_000_000_000_000, 750, 0},          // 7*10^12 leases
		{maxInt, 750, 0},                     // the largest count
		{maxInt, 1, 0},                       // and target 1
		{maxQ*750 + 749, 750, 0},             // e/t = maxQ, time.Second*e/t just past the limit
		{maxQ*750 + 749, 750, -1},            // the same, with a negative gap
		{750_000, 750, math.MinInt64 + 1},    // a 1000s delay, a gap of -292 years: past the limit
		{750_000, 750, -(1 << 62)},           // a gap of -146 years, plus 2^62: fits
		{maxInt, 750, math.MaxInt64},         // e/t past the limit, the largest gap
		{maxQ * 750, 750, time.Second},       // e/t = maxQ, a positive gap: fits
		{maxQ*750 + 749, 750, math.MaxInt64}, // e/t = maxQ, the largest gap: fits
	}
	for _, c := range cases {
		got := int64(promoteDelay(c.e, c.t, c.gap))
		exact, fits := truncDelay(c.e, c.t, c.gap)
		switch {
		case !fits && got != math.MaxInt64:
			t.Errorf("promoteDelay(%d, %d, %d) = %d, want math.MaxInt64 (the exact delay exceeds int64)", c.e, c.t, c.gap, got)
		case fits && got < exact:
			t.Errorf("promoteDelay(%d, %d, %d) = %d, below the exact delay %d", c.e, c.t, c.gap, got, exact)
		case fits && got != exact && c.e/c.t <= maxQ:
			t.Errorf("promoteDelay(%d, %d, %d) = %d, want the exact delay %d", c.e, c.t, c.gap, got, exact)
		}
	}
}

// TestPromoteSaturatedDelayRefresh: the pile-up refresh with a saturated delay,
// as Promote does it (refresh(addDurationSat(delay, extend))): the expiry stays
// saturated, now + math.MaxInt64 (292 years), whatever the extension and TTL.
func TestPromoteSaturatedDelayRefresh(t *testing.T) {
	delay := promoteDelay(7_000_000_000_000, 750, 0)
	if delay != math.MaxInt64 {
		t.Fatalf("promoteDelay(7*10^12, 750, 0) = %d, want math.MaxInt64", delay)
	}
	for _, extend := range []time.Duration{0, time.Second, -time.Hour, math.MaxInt64, math.MinInt64} {
		for _, ttl := range []int64{1, MaxLeaseTTL} {
			l := NewLease(1, ttl)
			l.refresh(addDurationSat(delay, extend))
			if rem := l.Remaining(); rem < math.MaxInt64-time.Hour {
				t.Errorf("extend %d, TTL %ds: Remaining() = %v after a saturated refresh, want about math.MaxInt64", extend, ttl, rem)
			}
		}
	}
}
