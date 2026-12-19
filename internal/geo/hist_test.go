package geo

import (
	"math"
	"testing"
	"time"
)

func TestHist(t *testing.T) {
	h := new(hist)
	for v := 1; v <= 100000; v++ {
		h.add(time.Duration(v))
	}
	for _, q := range []float64{0.5, 0.95, 0.99} {
		want := q * 100000
		got := h.at(q)
		if got < want || got > want*(1+1.0/subBuckets)+1 {
			t.Fatalf("q=%v: got %v, want within [%v, %v]", q, got, want, want*(1+1.0/subBuckets))
		}
	}

	one := new(hist)
	one.add(1234 * time.Microsecond)
	for _, q := range []float64{0, 0.5, 0.99} {
		if got := one.at(q); got < 1234000 || got > 1234000*(1+1.0/subBuckets) {
			t.Fatalf("single sample q=%v: %v", q, got)
		}
	}
	if got := new(hist).at(0.99); got != 0 || math.IsNaN(got) {
		t.Fatalf("empty histogram: %v", got)
	}
}
