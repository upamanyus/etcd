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
	"math/rand"
	"testing"
	"time"
)

// floatDelay is upstream Promote's float64 computation of delay, verbatim.
func floatDelay(expires, targetExpiresPerSecond int, gap time.Duration) time.Duration {
	rateDelay := float64(time.Second) * (float64(expires) / float64(targetExpiresPerSecond))
	rateDelay -= float64(gap)
	return time.Duration(rateDelay)
}

// exactDelay is time.Second*e/t - gap truncated toward zero, in big rationals,
// and whether that value is an integer.
func exactDelay(e, t int, gap time.Duration) (time.Duration, bool) {
	x := new(big.Rat).SetFrac(new(big.Int).Mul(big.NewInt(int64(time.Second)), big.NewInt(int64(e))), big.NewInt(int64(t)))
	x.Sub(x, new(big.Rat).SetInt64(int64(gap)))
	q := new(big.Int).Quo(x.Num(), x.Denom()) // truncates toward zero
	return time.Duration(q.Int64()), x.IsInt()
}

// exactFits reports whether time.Second*e/t - gap truncated toward zero is an int64.
func exactFits(e, t int, gap time.Duration) bool {
	x := new(big.Rat).SetFrac(new(big.Int).Mul(big.NewInt(int64(time.Second)), big.NewInt(int64(e))), big.NewInt(int64(t)))
	x.Sub(x, new(big.Rat).SetInt64(int64(gap)))
	return new(big.Int).Quo(x.Num(), x.Denom()).IsInt64()
}

type delayStats struct {
	cases, equal, mismatch, mismatchNonInt int
	intAbove, intBelow                     int // int = float+1, int = float-1
	maxDiff                                int64
}

func (s *delayStats) check(t *testing.T, e, tg int, gap time.Duration) {
	s.cases++
	got := promoteDelay(e, tg, gap)
	want := floatDelay(e, tg, gap)
	if got == want {
		s.equal++
		return
	}
	s.mismatch++
	d := int64(got - want)
	if d > 0 {
		s.intAbove++
	} else {
		s.intBelow++
	}
	if d < 0 {
		d = -d
	}
	if d > s.maxDiff {
		s.maxDiff = d
	}
	if _, isInt := exactDelay(e, tg, gap); !isInt {
		s.mismatchNonInt++
	}
	if d > 1 {
		t.Errorf("promoteDelay(%d, %d, %d) = %d, float form %d", e, tg, gap, got, want)
	}
}

func (s *delayStats) report(t *testing.T, name string) {
	t.Logf("%s: %d cases, %d equal, %d differ (int above float %d, below %d; %d where the exact value is not an integer), max |diff| %dns",
		name, s.cases, s.equal, s.mismatch, s.intAbove, s.intBelow, s.mismatchNonInt, s.maxDiff)
}

// TestPromoteDelayExhaustiveSmall: every target 1..1500 (revoke rates 2..2000),
// every expires in (target, 4*target+64], gaps -3..3 ns and +-1s.
func TestPromoteDelayExhaustiveSmall(t *testing.T) {
	var s delayStats
	gaps := []time.Duration{-time.Second, -3, -2, -1, 0, 1, 2, 3, time.Second}
	for tg := 1; tg <= 1500; tg++ {
		for e := tg + 1; e <= 4*tg+64; e++ {
			for _, g := range gaps {
				s.check(t, e, tg, g)
			}
		}
	}
	s.report(t, "exhaustive small")
}

// TestPromoteDelayEtcdRates: etcd's revoke rate 1000 (target 750) and the tests'
// rate 10 (target 7), every expires up to 10^7 leases, with the gap 0, the
// previous delay (about the largest gap Promote's loop admits), and a random gap
// in [-1ms, previous delay].
func TestPromoteDelayEtcdRates(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, tg := range []int{750, 7} {
		var s delayStats
		for e := tg + 1; e <= 10_000_000; e++ {
			prev := time.Duration(int64(time.Second) * int64(e-1) / int64(tg))
			s.check(t, e, tg, 0)
			s.check(t, e, tg, prev)
			s.check(t, e, tg, time.Duration(rng.Int63n(int64(prev)+int64(time.Millisecond)+1))-time.Millisecond)
		}
		s.report(t, "target "+big.NewInt(int64(tg)).String())
	}
}

// TestPromoteDelayRandom: random targets up to 2^20, expires up to 2^20 times
// the target (and below 2^33), gaps up to +-2^50 ns (13 days); the integer form
// is also checked against the exact rational value on every 20th case.
func TestPromoteDelayRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	var s delayStats
	exactChecked := 0
	for i := 0; i < 20_000_000; i++ {
		tg := 1 + rng.Intn(1<<(1+rng.Intn(20)))
		e := tg + 1 + rng.Intn(tg<<(rng.Intn(21)))
		if e >= 1<<33 {
			e = tg + 1
		}
		var g time.Duration
		switch rng.Intn(3) {
		case 0:
			g = time.Duration(rng.Int63n(1<<51) - 1<<50)
		case 1:
			g = time.Duration(rng.Int63n(1<<(1+rng.Intn(40)))) - 1<<10
		default:
			g = time.Duration(int64(time.Second)*int64(e)/int64(tg) + rng.Int63n(5) - 2)
		}
		s.check(t, e, tg, g)
		if i%20 == 0 {
			exactChecked++
			if want, _ := exactDelay(e, tg, g); promoteDelay(e, tg, g) != want {
				t.Fatalf("promoteDelay(%d, %d, %d) = %d, exact %d", e, tg, g, promoteDelay(e, tg, g), want)
			}
		}
	}
	s.report(t, "random")
	t.Logf("random: %d cases checked against the exact rational value", exactChecked)
}

// TestPromoteDelayEdges: the extremes of the ranges, against the exact
// rational value. Where time.Second*e/t and |gap| are at most 2^50 ns (13 days),
// the float form is within 1ns; beyond, its error grows with the magnitude (its
// spacing at 2^53 ns is 2ns, at 2^62 ns 1024ns), which is logged, not checked.
func TestPromoteDelayEdges(t *testing.T) {
	var in, out delayStats
	for _, tg := range []int{1, 2, 3, 7, 750, 1000, 1 << 20, 1<<33 - 1, 1 << 33} {
		for _, e := range []int{tg + 1, tg + 2, 2 * tg, 3 * tg, 1 << 20, 1 << 30, 1<<33 - 1, tg * 1000, tg<<10 + 1, tg * 1125899, tg*1125899 + tg - 1} {
			if e <= tg || e/tg >= 1<<33 {
				continue
			}
			for _, g := range []time.Duration{0, 1, -1, time.Second, 1 << 50, -(1 << 50), 1 << 53, -(1 << 53)} {
				if want, _ := exactDelay(e, tg, g); promoteDelay(e, tg, g) != want {
					t.Errorf("promoteDelay(%d, %d, %d) = %d, exact %d", e, tg, g, promoteDelay(e, tg, g), want)
				}
				if int64(time.Second)*int64(e/tg+1) <= 1<<50 && g <= 1<<50 && g >= -(1<<50) {
					in.check(t, e, tg, g)
					continue
				}
				out.cases++
				d := int64(promoteDelay(e, tg, g) - floatDelay(e, tg, g))
				if d < 0 {
					d = -d
				}
				if d == 0 {
					out.equal++
				} else {
					out.mismatch++
				}
				if d > out.maxDiff {
					out.maxDiff = d
				}
			}
		}
	}
	in.report(t, "edges within 2^50ns")
	t.Logf("edges beyond 2^50ns (not checked): %d cases, %d equal, %d differ, max |diff| %dns", out.cases, out.equal, out.mismatch, out.maxDiff)
	// a revoke rate of 1: target 0, where the float form divides by zero
	t.Logf("target 0: promoteDelay(1, 0, 0) = %d (as target 1); float form %d", promoteDelay(1, 0, 0), floatDelay(1, 0, 0))
}

// TestPromoteDelayLargeCounts: lease counts near and above 9.2*10^9 (where
// time.Second*e no longer fits in an int64) up to the int64 limit, for targets
// with time.Second*e/t still an int64: the integer form is the exact value, so
// no intermediate overflows. The float form's error there is logged.
func TestPromoteDelayLargeCounts(t *testing.T) {
	const maxInt = int(^uint(0) >> 1)
	var cases, equal, maxDiff, saturated int64
	check := func(e, tg int, g time.Duration) {
		if e <= tg {
			return
		}
		if e/tg > maxInt/int(time.Second) || !exactFits(e, tg, g) {
			// saturated: math.MaxInt64 (TestPromoteDelayNoWrap)
			saturated++
			if got := promoteDelay(e, tg, g); got != math.MaxInt64 {
				t.Errorf("promoteDelay(%d, %d, %d) = %d, want math.MaxInt64", e, tg, g, got)
			}
			return
		}
		cases++
		want, _ := exactDelay(e, tg, g)
		if got := promoteDelay(e, tg, g); got != want {
			t.Errorf("promoteDelay(%d, %d, %d) = %d, exact %d", e, tg, g, got, want)
		}
		d := int64(promoteDelay(e, tg, g) - floatDelay(e, tg, g))
		if d < 0 {
			d = -d
		}
		if d == 0 {
			equal++
		}
		if d > maxDiff {
			maxDiff = d
		}
	}
	rng := rand.New(rand.NewSource(3))
	// the largest e/t for which time.Second*(e/t) fits
	maxQ := maxInt / int(time.Second)
	for _, tg := range []int{1, 2, 7, 750, 1000, 1 << 20, 1 << 33, 9223372036} {
		es := []int{9_200_000_000, 9_223_372_036, 9_223_372_037, 9_300_000_000, 1e12, 6_917_529_027_641, maxInt}
		if maxQ < maxInt/tg {
			es = append(es, maxQ*tg-1, maxQ*tg, maxQ*tg+tg-1, (maxQ-1)*tg+tg-1)
		}
		for i := 0; i < 100_000; i++ {
			es = append(es, 9_000_000_000+rng.Intn(1<<40))
			if maxQ < maxInt/tg {
				es = append(es, maxQ*tg-rng.Intn(1<<40))
			} else {
				es = append(es, maxInt-rng.Intn(1<<40))
			}
		}
		for _, e := range es {
			for _, g := range []time.Duration{0, 1, -1, time.Second, -time.Second, 1 << 50, -(1 << 50)} {
				check(e, tg, g)
			}
		}
	}
	t.Logf("large counts: %d cases checked against the exact value; float form equal in %d, max |int - float| %dns; %d saturated to math.MaxInt64", cases, equal, maxDiff, saturated)
	// past the int64 range: e/t > maxQ, where the float form's conversion is
	// implementation-dependent and the integer form saturates
	for _, c := range [][2]int{{6_917_529_028_000, 750}, {maxInt, 750}, {maxInt, 1}} {
		t.Logf("out of range: e=%d t=%d: exact fits %v, int %d, float %d", c[0], c[1], exactFits(c[0], c[1], 0), promoteDelay(c[0], c[1], 0), floatDelay(c[0], c[1], 0))
	}
}
