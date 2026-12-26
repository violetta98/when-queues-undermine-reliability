package main

import (
	"math"
	"testing"
)

// The variable profile must keep the mean rate, follow the sine, and be
// reproducible from its seed.
func TestNHPPProfile(t *testing.T) {
	c := producerCfg{rate: 1000, durSec: 660, profile: "nhpp:60:0.5:1", t0Ns: 1}
	p, n := newPacer(c)
	if math.Abs(float64(n)-660000)/660000 > 0.01 {
		t.Fatalf("total %d, want about 660000", n)
	}
	var peak, trough int
	for _, o := range p.offs {
		ph := math.Mod(o, 60)
		if ph >= 10 && ph < 20 {
			peak++
		} else if ph >= 40 && ph < 50 {
			trough++
		}
	}
	if r := float64(peak) / float64(trough); r < 2.5 || r > 3.5 {
		t.Fatalf("peak/trough ratio %.2f, want about 3", r)
	}
	q, m := newPacer(c)
	if m != n || q.offs[n/2] != p.offs[n/2] {
		t.Fatal("same seed gave a different schedule")
	}
	c.profile = "const"
	if _, k := newPacer(c); k != 660000 {
		t.Fatalf("const total %d", k)
	}
}
