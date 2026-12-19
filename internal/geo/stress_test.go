package geo

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func load(b *testing.B, n int, span float64) (*Index, []Position) {
	b.Helper()
	x := mustIndex(b, 9)
	ps := scatter(rand.New(rand.NewPCG(1, 2)), n, benchLat, benchLng, span)
	for _, p := range ps {
		mustUpdate(b, x, p)
	}
	return x, ps
}

func heapBytes() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func spread(b *testing.B, x *Index, r *rand.Rand, span float64) {
	measure(b, query(b, x, r, span))
}

func BenchmarkFleetSize(b *testing.B) {
	for _, n := range []int{20000, 100000, 500000, 1000000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			before := heapBytes()
			x, _ := load(b, n, benchSpan)
			perVehicle := float64(heapBytes()-before) / float64(n)
			spread(b, x, rand.New(rand.NewPCG(5, 6)), benchSpan)
			b.ReportMetric(perVehicle, "heap-B/vehicle")
			runtime.KeepAlive(x)
		})
	}
}

func BenchmarkHotCell(b *testing.B) {
	for _, span := range []float64{0.3, 0.05, 0.01, 0.002} {
		b.Run(fmt.Sprintf("span=%g", span), func(b *testing.B) {
			x, _ := load(b, benchFleet, span)
			spread(b, x, rand.New(rand.NewPCG(5, 6)), span)
		})
	}
}

func BenchmarkUpdateParallel(b *testing.B) {
	for _, procs := range []int{1, 2, 4, 8, 16} {
		b.Run(fmt.Sprintf("writers=%d", procs), func(b *testing.B) {
			x, ps := load(b, benchFleet, benchSpan)
			var clock atomic.Int64
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
			start := time.Now()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				r := rand.New(rand.NewPCG(rand.Uint64(), 0))
				for pb.Next() {
					i := clock.Add(1)
					p := ps[r.IntN(len(ps))]
					p.Lat += (r.Float64() - 0.5) * 0.001
					p.Lng += (r.Float64() - 0.5) * 0.001
					p.Seq = uint64(i) + 1
					x.Update(p)
				}
			})
			b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "updates/s")
		})
	}
}

func BenchmarkMixedLoad(b *testing.B) {
	for _, per := range []int{1, 4} {
		b.Run(fmt.Sprintf("readers=%d", per*runtime.GOMAXPROCS(0)), func(b *testing.B) {
			x, ps := load(b, benchFleet, benchSpan)
			var stop atomic.Bool
			var applied atomic.Int64
			done := make(chan struct{})
			go func() {
				defer close(done)
				r := rand.New(rand.NewPCG(7, 8))
				for i := 1; !stop.Load(); i++ {
					p := ps[i%len(ps)]
					p.Lat += (r.Float64() - 0.5) * 0.001
					p.Lng += (r.Float64() - 0.5) * 0.001
					p.Seq = uint64(i) + 1
					if ok, _ := x.Update(p); ok {
						applied.Add(1)
					}
				}
			}()

			b.SetParallelism(per)
			start := time.Now()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				r := rand.New(rand.NewPCG(rand.Uint64(), 0))
				for pb.Next() {
					lat := benchLat + (r.Float64()-0.5)*benchSpan
					lng := benchLng + (r.Float64()-0.5)*benchSpan
					x.Nearest(lat, lng, 10, 5000)
				}
			})
			b.StopTimer()
			elapsed := time.Since(start).Seconds()
			stop.Store(true)
			<-done
			b.ReportMetric(float64(b.N)/elapsed, "queries/s")
			b.ReportMetric(float64(applied.Load())/elapsed, "updates/s")
		})
	}
}

func BenchmarkHotCellDense(b *testing.B) {
	for _, n := range []int{20000, 50000, 100000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			x, _ := load(b, n, 0.002)
			spread(b, x, rand.New(rand.NewPCG(5, 6)), 0.002)
		})
	}
}

func BenchmarkHotCellUnderIngest(b *testing.B) {
	for _, batch := range []bool{false, true} {
		b.Run(fmt.Sprintf("batch=%v", batch), func(b *testing.B) {
			hotIngest(b, batch)
		})
	}
}

func hotIngest(b *testing.B, batch bool) {
	const span = 0.002
	x, ps := load(b, benchFleet, span)
	var stop atomic.Bool
	var applied atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := rand.New(rand.NewPCG(7, 8))
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		start := time.Now()
		var pending []Position
		for i := 0; !stop.Load(); {
			<-tick.C
			due := int(time.Since(start).Seconds() * benchFleet)
			for ; i < due; i++ {
				p := ps[i%len(ps)]
				p.Lat = benchLat + (r.Float64()-0.5)*span
				p.Lng = benchLng + (r.Float64()-0.5)*span
				p.Seq = uint64(i) + 2
				if !batch {
					if ok, _ := x.Update(p); ok {
						applied.Add(1)
					}
					continue
				}
				pending = append(pending, p)
			}
			if len(pending) > 0 {
				n, _ := x.Apply(pending)
				applied.Add(int64(n))
				pending = pending[:0]
			}
		}
	}()

	began := time.Now()
	spread(b, x, rand.New(rand.NewPCG(9, 10)), span)
	b.StopTimer()
	elapsed := time.Since(began)
	stop.Store(true)
	<-done
	b.ReportMetric(float64(applied.Load())/elapsed.Seconds(), "updates/s")
}

func BenchmarkEmptyArea(b *testing.B) {
	for _, res := range []int{9, 10} {
		for _, radius := range []float64{1000, 5000, 20000} {
			b.Run(fmt.Sprintf("res=%d/radius=%g", res, radius), func(b *testing.B) {
				x := mustIndex(b, res)
				mustUpdate(b, x, Position{ID: "far", Lat: 45, Lng: 35, Seq: 1})
				b.ReportAllocs()
				for b.Loop() {
					got, err := x.Nearest(benchLat, benchLng, 10, radius)
					if err != nil || len(got) != 0 {
						b.Fatal(got, err)
					}
				}
			})
		}
	}
}

func BenchmarkTombstones(b *testing.B) {
	for _, n := range []int{20000, 100000, 1000000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			before := heapBytes()
			x, ps := load(b, n, benchSpan)
			live := heapBytes()
			for _, p := range ps {
				x.Remove(p.ID)
			}
			gone := heapBytes()
			for i := 0; b.Loop(); i++ {
				if ok, _ := x.Update(ps[i%n]); ok {
					b.Fatal("stale update accepted after Remove")
				}
			}
			b.ReportMetric(float64(live-before)/float64(n), "heap-B/vehicle")
			b.ReportMetric(float64(gone-before)/float64(n), "heap-B/removed")
			runtime.KeepAlive(x)
		})
	}
}
