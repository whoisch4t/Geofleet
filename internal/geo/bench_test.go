package geo

import (
	"fmt"
	"math/bits"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	benchFleet = 20000
	benchLat   = 41.02
	benchLng   = 29.0
	benchSpan  = 0.3
	subBuckets = 32
)

func fleet(b *testing.B, res int) (*Index, []Position) {
	b.Helper()
	x := mustIndex(b, res)
	ps := scatter(rand.New(rand.NewPCG(1, 2)), benchFleet, benchLat, benchLng, benchSpan)
	for _, p := range ps {
		mustUpdate(b, x, p)
	}
	return x, ps
}

var clockStep = sync.OnceValue(func() time.Duration {
	step := time.Hour
	for i := 0; i < 1000000; i++ {
		a := time.Now()
		if d := time.Since(a); d > 0 && d < step {
			step = d
		}
	}
	return step
})

type hist struct {
	n     [64 * subBuckets]uint64
	total uint64
}

func (h *hist) add(d time.Duration) {
	v := uint64(max(d, 1))
	e := bits.Len64(v) - 1
	var m uint64
	if e >= 5 {
		m = (v >> (e - 5)) & (subBuckets - 1)
	} else {
		m = (v << (5 - e)) & (subBuckets - 1)
	}
	h.n[e*subBuckets+int(m)]++
	h.total++
}

func (h *hist) at(q float64) float64 {
	want := uint64(q * float64(h.total))
	seen := uint64(0)
	for i, c := range h.n {
		seen += c
		if seen > want {
			e, m := i/subBuckets, uint64(i%subBuckets)
			if e < 5 {
				return float64(uint64(1) << (e + 1))
			}
			return float64((subBuckets + m + 1) << (e - 5))
		}
	}
	return 0
}

func gcCount() uint32 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.NumGC
}

func measure(b *testing.B, op func()) {
	b.Helper()
	h := new(hist)
	gc := gcCount()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		start := time.Now()
		op()
		h.add(time.Since(start))
	}
	b.StopTimer()
	b.ReportMetric(float64(gcCount()-gc), "gcs")
	if step := clockStep(); step > time.Microsecond {
		b.Logf("percentiles skipped: monotonic clock step is %v on this host", step)
		return
	}
	b.ReportMetric(h.at(0.50), "p50-ns")
	b.ReportMetric(h.at(0.95), "p95-ns")
	b.ReportMetric(h.at(0.99), "p99-ns")
}

func query(b *testing.B, x *Index, r *rand.Rand, span float64) func() {
	return func() {
		lat := benchLat + (r.Float64()-0.5)*span
		lng := benchLng + (r.Float64()-0.5)*span
		if _, err := x.Nearest(lat, lng, 10, 5000); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClock(b *testing.B) {
	var sink time.Duration
	for b.Loop() {
		start := time.Now()
		sink += time.Since(start)
	}
	runtime.KeepAlive(sink)
}

func BenchmarkUpdate(b *testing.B) {
	for _, res := range []int{8, 9, 10} {
		b.Run(fmt.Sprintf("res=%d", res), func(b *testing.B) {
			x, ps := fleet(b, res)
			r := rand.New(rand.NewPCG(3, 4))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				p := ps[i%len(ps)]
				p.Lat += (r.Float64() - 0.5) * 0.001
				p.Lng += (r.Float64() - 0.5) * 0.001
				p.Seq = uint64(i) + 2
				if _, err := x.Update(p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkApply(b *testing.B) {
	for _, size := range []int{1, 16, 256, 4096} {
		b.Run(fmt.Sprintf("batch=%d", size), func(b *testing.B) {
			x, ps := fleet(b, 9)
			r := rand.New(rand.NewPCG(3, 4))
			batch := make([]Position, size)
			seq := uint64(1)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				for j := range batch {
					p := ps[(i*size+j)%len(ps)]
					p.Lat += (r.Float64() - 0.5) * 0.001
					p.Lng += (r.Float64() - 0.5) * 0.001
					seq++
					p.Seq = seq
					batch[j] = p
				}
				if n, _ := x.Apply(batch); n != size {
					b.Fatalf("applied %d of %d", n, size)
				}
			}
			b.StopTimer()
			per := float64(b.Elapsed().Nanoseconds()) / float64(b.N*size)
			b.ReportMetric(per, "ns/position")
			b.ReportMetric(1e9/per, "positions/s")
		})
	}
}

func BenchmarkNearest(b *testing.B) {
	for _, res := range []int{8, 9, 10} {
		b.Run(fmt.Sprintf("res=%d", res), func(b *testing.B) {
			x, _ := fleet(b, res)
			measure(b, query(b, x, rand.New(rand.NewPCG(5, 6)), benchSpan))
		})
	}
}

func BenchmarkNearestUnderIngest(b *testing.B) {
	x, ps := fleet(b, 9)
	var stop atomic.Bool
	var applied atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := rand.New(rand.NewPCG(7, 8))
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		start := time.Now()
		for i := 0; !stop.Load(); {
			<-tick.C
			due := int(time.Since(start).Seconds() * benchFleet)
			for ; i < due; i++ {
				p := ps[i%len(ps)]
				p.Lat += (r.Float64() - 0.5) * 0.001
				p.Lng += (r.Float64() - 0.5) * 0.001
				p.Seq = uint64(i) + 2
				if ok, _ := x.Update(p); ok {
					applied.Add(1)
				}
			}
		}
	}()

	began := time.Now()
	measure(b, query(b, x, rand.New(rand.NewPCG(9, 10)), benchSpan))
	elapsed := time.Since(began)
	stop.Store(true)
	<-done
	b.ReportMetric(float64(applied.Load())/elapsed.Seconds(), "updates/s")
}
