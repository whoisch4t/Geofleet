package geo

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/uber/h3-go/v4"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func mustIndex(t testing.TB, res int) *Index {
	t.Helper()
	x, err := New(res)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

func mustUpdate(t testing.TB, x *Index, p Position) {
	t.Helper()
	ok, err := x.Update(p)
	if err != nil || !ok {
		t.Fatalf("update %v: ok=%v err=%v", p, ok, err)
	}
}

func wrap(lng float64) float64 {
	for lng > 180 {
		lng -= 360
	}
	for lng < -180 {
		lng += 360
	}
	return lng
}

func scatter(r *rand.Rand, n int, lat, lng, span float64) []Position {
	ps := make([]Position, n)
	for i := range ps {
		ps[i] = Position{
			ID:  fmt.Sprintf("v%05d", i),
			Lat: math.Max(-90, math.Min(90, lat+(r.Float64()-0.5)*span)),
			Lng: wrap(lng + (r.Float64()-0.5)*span),
			Seq: 1,
		}
	}
	return ps
}

func spray(r *rand.Rand, n int, lat, lng, maxDist float64) []Position {
	ps := make([]Position, n)
	for i := range ps {
		pLat, pLng := around(r, lat, lng, maxDist)
		ps[i] = Position{ID: fmt.Sprintf("v%05d", i), Lat: pLat, Lng: pLng, Seq: 1}
	}
	return ps
}

func build(t testing.TB, res int, ps []Position) *Index {
	t.Helper()
	x := mustIndex(t, res)
	for _, p := range ps {
		mustUpdate(t, x, p)
	}
	return x
}

func verify(t *testing.T, x *Index, all []Position, lat, lng float64, k int, radius float64) []Match {
	t.Helper()
	got, err := x.Nearest(lat, lng, k, radius)
	if err != nil {
		t.Fatalf("query (%f,%f): %v", lat, lng, err)
	}
	expectNearest(t, got, all, lat, lng, k, radius)
	return got
}

func ids(m []Match) []string {
	s := make([]string, len(m))
	for i := range m {
		s[i] = m[i].ID
	}
	return s
}

func TestNearestMatchesBruteForce(t *testing.T) {
	cases := []struct {
		name   string
		res    int
		n      int
		lat    float64
		lng    float64
		span   float64
		k      int
		radius float64
	}{
		{"istanbul dense", 9, 5000, 41.02, 29.0, 0.3, 10, 5000},
		{"istanbul sparse", 9, 200, 41.02, 29.0, 0.3, 10, 20000},
		{"coarse cells", 7, 3000, 41.02, 29.0, 0.3, 10, 10000},
		{"fine cells", 11, 3000, 41.02, 29.0, 0.05, 10, 2000},
		{"high latitude", 9, 3000, 69.65, 18.95, 0.2, 10, 5000},
		{"antimeridian", 9, 3000, -17.7, 179.95, 0.2, 10, 8000},
		{"equator", 9, 3000, 0, 36.8, 0.2, 10, 5000},
		{"equator antimeridian", 8, 3000, 0, -179.98, 0.3, 10, 8000},
		{"north pole", 9, 3000, 89.99, 0, 0.02, 10, 3000},
		{"south pole", 7, 3000, -89.95, 120, 0.1, 10, 20000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := rand.New(rand.NewPCG(1, uint64(tc.res)))
			ps := scatter(r, tc.n, tc.lat, tc.lng, tc.span)
			x := build(t, tc.res, ps)
			for q := 0; q < 200; q++ {
				lat := math.Max(-90, math.Min(90, tc.lat+(r.Float64()-0.5)*tc.span))
				lng := wrap(tc.lng + (r.Float64()-0.5)*tc.span)
				verify(t, x, ps, lat, lng, tc.k, tc.radius)
			}
		})
	}
}

func TestNearestPoles(t *testing.T) {
	for _, lat := range []float64{90, -90} {
		t.Run(fmt.Sprint(lat), func(t *testing.T) {
			r := rand.New(rand.NewPCG(2, 2))
			ps := spray(r, 2000, lat, 0, 20000)
			x := build(t, 8, ps)
			for _, lng := range []float64{-180, -90, 0, 45, 180} {
				verify(t, x, ps, lat, lng, 10, 15000)
			}
			for q := 0; q < 100; q++ {
				qLat, qLng := around(r, lat, 0, 10000)
				verify(t, x, ps, qLat, qLng, 10, 15000)
			}
		})
	}
}

func TestNearestAllPentagons(t *testing.T) {
	for _, res := range []int{1, 4, 9, 12} {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			edge, err := h3.HexagonEdgeLengthAvgM(res)
			if err != nil {
				t.Fatal(err)
			}
			pents, err := h3.Pentagons(res)
			if err != nil {
				t.Fatal(err)
			}
			r := rand.New(rand.NewPCG(3, uint64(res)))
			for _, p := range pents {
				c, _ := p.LatLng()
				ps := spray(r, 600, c.Lat, c.Lng, 8*edge)
				x := build(t, res, ps)
				for q := 0; q < 30; q++ {
					qLat, qLng := around(r, c.Lat, c.Lng, 4*edge)
					verify(t, x, ps, qLat, qLng, 10, 6*edge)
				}
				verify(t, x, ps, c.Lat, c.Lng, 10, 6*edge)
			}
		})
	}
}

func TestNearestIcosahedronEdges(t *testing.T) {
	arcs := edgeArcs(t)
	for _, res := range []int{3, 8} {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			edge, _ := h3.HexagonEdgeLengthAvgM(res)
			r := rand.New(rand.NewPCG(4, uint64(res)))
			for _, a := range arcs {
				lat, lng := onArc(r, a)
				ps := spray(r, 500, lat, lng, 8*edge)
				x := build(t, res, ps)
				for q := 0; q < 10; q++ {
					qLat, qLng := around(r, lat, lng, 3*edge)
					verify(t, x, ps, qLat, qLng, 10, 6*edge)
				}
			}
		})
	}
}

func TestNearestGlobal(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 5))
	ps := make([]Position, 3000)
	for i := range ps {
		lat, lng := globe(r)
		ps[i] = Position{ID: fmt.Sprintf("v%05d", i), Lat: lat, Lng: lng, Seq: 1}
	}
	for _, res := range []int{0, 2, 4} {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			x := build(t, res, ps)
			for q := 0; q < 60; q++ {
				lat, lng := globe(r)
				for _, k := range []int{1, 10, 100} {
					verify(t, x, ps, lat, lng, k, 1500000)
				}
			}
		})
	}
}

func TestNearestEveryResolution(t *testing.T) {
	for res := 0; res <= h3.MaxResolution; res++ {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			edge, err := h3.HexagonEdgeLengthAvgM(res)
			if err != nil {
				t.Fatal(err)
			}
			r := rand.New(rand.NewPCG(6, uint64(res)))
			lat, lng := globe(r)
			ps := spray(r, 800, lat, lng, 20*edge)
			x := build(t, res, ps)
			for q := 0; q < 40; q++ {
				qLat, qLng := around(r, lat, lng, 15*edge)
				verify(t, x, ps, qLat, qLng, 10, 8*edge)
			}
		})
	}
}

func TestNearestCellBoundaries(t *testing.T) {
	for _, res := range []int{5, 9, 11} {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			r := rand.New(rand.NewPCG(7, uint64(res)))
			origin, err := h3.LatLngToCell(h3.NewLatLng(41.02, 29.0), res)
			if err != nil {
				t.Fatal(err)
			}
			disk, err := origin.GridDisk(3)
			if err != nil {
				t.Fatal(err)
			}
			var pts [][2]float64
			for _, c := range disk {
				b, err := c.Boundary()
				if err != nil {
					t.Fatal(err)
				}
				for i, v := range b {
					w := b[(i+1)%len(b)]
					pts = append(pts, [2]float64{v.Lat, v.Lng}, [2]float64{(v.Lat + w.Lat) / 2, (v.Lng + w.Lng) / 2})
				}
			}
			var ps []Position
			for i, p := range pts {
				for j, off := range []float64{0, 1e-9, -1e-9} {
					ps = append(ps, Position{ID: fmt.Sprintf("b%04d-%d", i, j), Lat: p[0] + off, Lng: p[1] - off, Seq: 1})
				}
			}
			x := build(t, res, ps)
			edge, _ := h3.HexagonEdgeLengthAvgM(res)
			for q := 0; q < 150; q++ {
				p := pts[r.IntN(len(pts))]
				verify(t, x, ps, p[0], p[1], 1+r.IntN(20), 3*edge)
			}
		})
	}
}

func TestNearestK(t *testing.T) {
	r := rand.New(rand.NewPCG(8, 8))
	ps := scatter(r, 300, 41.02, 29.0, 0.05)
	x := build(t, 9, ps)
	for _, k := range []int{1, 2, 10, 64, 65, 100, 299, 300, 301, 100000} {
		for q := 0; q < 10; q++ {
			got := verify(t, x, ps, 41.02+(r.Float64()-0.5)*0.05, 29.0+(r.Float64()-0.5)*0.05, k, 50000)
			if want := min(k, len(ps)); len(got) != want {
				t.Fatalf("k=%d: %d results, want %d", k, len(got), want)
			}
		}
	}
}

func TestNearestTies(t *testing.T) {
	x := mustIndex(t, 9)
	var ps []Position
	for _, id := range []string{"e", "b", "d", "a", "c"} {
		p := Position{ID: id, Lat: 41.0, Lng: 29.001, Seq: 1}
		ps = append(ps, p)
		mustUpdate(t, x, p)
	}
	near := Position{ID: "z", Lat: 41.0, Lng: 29.0005, Seq: 1}
	mustUpdate(t, x, near)
	ps = append(ps, near)

	got := verify(t, x, ps, 41.0, 29.0, 6, 1000)
	if fmt.Sprint(ids(got)) != "[z a b c d e]" {
		t.Fatalf("tie order %v", ids(got))
	}
	got = verify(t, x, ps, 41.0, 29.0, 3, 1000)
	if fmt.Sprint(ids(got)) != "[z a b]" {
		t.Fatalf("k cutting a tie group kept %v", ids(got))
	}
}

func TestNearestRadiusEdge(t *testing.T) {
	x := mustIndex(t, 9)
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0123, Lng: 29.0456, Seq: 1})
	got, err := x.Nearest(41.0, 29.0, 1, 10000)
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
	d := got[0].Dist
	if got, _ := x.Nearest(41.0, 29.0, 1, d); len(got) != 1 || got[0].Dist != d {
		t.Fatalf("radius == Dist excluded the vehicle: %v", got)
	}
	if got, _ := x.Nearest(41.0, 29.0, 1, math.Nextafter(d, 0)); len(got) != 0 {
		t.Fatalf("radius just below Dist included the vehicle: %v", got)
	}
}

func TestChurnMatchesBruteForce(t *testing.T) {
	x := mustIndex(t, 9)
	r := rand.New(rand.NewPCG(11, 12))
	live := map[string]Position{}

	for step := 1; step <= 20000; step++ {
		id := fmt.Sprintf("v%03d", r.IntN(300))
		if r.IntN(10) == 0 {
			_, had := live[id]
			if x.Remove(id) != had {
				t.Fatalf("step %d: remove %s returned %v, want %v", step, id, !had, had)
			}
			delete(live, id)
			continue
		}
		p := Position{
			ID:  id,
			Lat: 41 + r.Float64()*0.02,
			Lng: 29 + r.Float64()*0.02,
			Seq: uint64(step),
		}
		mustUpdate(t, x, p)
		live[id] = p

		if step%500 != 0 {
			continue
		}
		checkIndex(t, x)
		ps := make([]Position, 0, len(live))
		for _, p := range live {
			ps = append(ps, p)
		}
		for q := 0; q < 20; q++ {
			verify(t, x, ps, 41+r.Float64()*0.02, 29+r.Float64()*0.02, 10, 3000)
		}
	}
	if x.Len() != len(live) {
		t.Fatalf("len %d, want %d", x.Len(), len(live))
	}
}

func TestApplyMatchesUpdate(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	stream := make([]Position, 30000)
	for i := range stream {
		p := Position{
			ID:    fmt.Sprintf("v%03d", r.IntN(400)),
			Lat:   41 + r.Float64()*0.02,
			Lng:   29 + r.Float64()*0.02,
			Epoch: uint64(i / 10000),
			Seq:   uint64(max(0, i%10000-r.IntN(50))),
		}
		switch r.IntN(100) {
		case 0:
			p.Lat = 95
		case 1:
			p.Lng = math.NaN()
		case 2:
			if i > 0 {
				p = stream[i-1]
			}
		}
		stream[i] = p
	}
	removals := map[int]string{}
	for i := 0; i < 300; i++ {
		removals[r.IntN(len(stream))] = fmt.Sprintf("v%03d", r.IntN(400))
	}

	one := mustIndex(t, 9)
	wantApplied, wantInvalid := 0, 0
	for i, p := range stream {
		if id, ok := removals[i]; ok {
			one.Remove(id)
		}
		ok, err := one.Update(p)
		switch {
		case err != nil:
			wantInvalid++
		case ok:
			wantApplied++
		}
	}

	many := mustIndex(t, 9)
	gotApplied, gotInvalid := 0, 0
	for i := 0; i < len(stream); {
		end := min(len(stream), i+1+r.IntN(1000))
		for j := i + 1; j < end; j++ {
			if _, ok := removals[j]; ok {
				end = j
				break
			}
		}
		if id, ok := removals[i]; ok {
			many.Remove(id)
		}
		a, inv := many.Apply(stream[i:end])
		gotApplied += a
		gotInvalid += inv
		i = end
	}

	if gotApplied != wantApplied || gotInvalid != wantInvalid {
		t.Fatalf("applied/invalid = %d/%d, want %d/%d", gotApplied, gotInvalid, wantApplied, wantInvalid)
	}
	checkIndex(t, one)
	checkIndex(t, many)
	if one.Len() != many.Len() || len(one.gone) != len(many.gone) {
		t.Fatalf("len %d/%d, tombstones %d/%d", many.Len(), one.Len(), len(many.gone), len(one.gone))
	}
	for id, s := range one.byID {
		want := one.cells[s.cell][s.i]
		m, ok := many.byID[id]
		if !ok || many.cells[m.cell][m.i] != want {
			t.Fatalf("%s differs after Apply", id)
		}
	}
	for id, m := range one.gone {
		if many.gone[id] != m {
			t.Fatalf("tombstone for %s differs", id)
		}
	}
}

func TestOrdering(t *testing.T) {
	steps := []struct {
		name  string
		epoch uint64
		seq   uint64
		at    time.Time
		lat   float64
		want  bool
	}{
		{"first", 1, 10, t0, 41.000, true},
		{"older seq", 1, 9, t0.Add(time.Hour), 41.001, false},
		{"same seq", 1, 10, t0, 41.002, false},
		{"newer seq, clock behind", 1, 11, t0.Add(-time.Hour), 41.003, true},
		{"restart resets seq", 2, 0, t0, 41.004, true},
		{"old epoch after restart", 1, 500, t0.Add(time.Hour), 41.005, false},
		{"seq continues in epoch", 2, 1, t0, 41.006, true},
	}
	x := mustIndex(t, 9)
	for _, s := range steps {
		ok, err := x.Update(Position{ID: "a", Lat: s.lat, Lng: 29, Epoch: s.epoch, Seq: s.seq, Time: s.at})
		if err != nil || ok != s.want {
			t.Fatalf("%s: ok=%v err=%v, want %v", s.name, ok, err, s.want)
		}
	}
	got, _ := x.Nearest(41, 29, 1, 5000)
	if len(got) != 1 || got[0].Lat != 41.006 || got[0].Epoch != 2 || got[0].Seq != 1 {
		t.Fatalf("final position %+v", got)
	}
	checkIndex(t, x)
}

func TestRemoveThenLateMessage(t *testing.T) {
	for _, viaApply := range []bool{false, true} {
		t.Run(fmt.Sprintf("apply=%v", viaApply), func(t *testing.T) {
			x := mustIndex(t, 9)
			send := func(p Position) bool {
				if viaApply {
					n, _ := x.Apply([]Position{p})
					return n == 1
				}
				ok, err := x.Update(p)
				if err != nil {
					t.Fatal(err)
				}
				return ok
			}
			if !send(Position{ID: "a", Lat: 41, Lng: 29, Epoch: 1, Seq: 5}) {
				t.Fatal("first update rejected")
			}
			if !x.Remove("a") {
				t.Fatal("remove failed")
			}
			for _, late := range []Position{
				{ID: "a", Lat: 41.1, Lng: 29, Epoch: 1, Seq: 3},
				{ID: "a", Lat: 41.1, Lng: 29, Epoch: 1, Seq: 5},
				{ID: "a", Lat: 41.1, Lng: 29, Epoch: 0, Seq: 99},
			} {
				if send(late) {
					t.Fatalf("late message %+v resurrected the vehicle", late)
				}
			}
			if x.Len() != 0 {
				t.Fatalf("len %d after rejected late messages", x.Len())
			}
			if !send(Position{ID: "a", Lat: 41.2, Lng: 29, Epoch: 1, Seq: 6}) {
				t.Fatal("newer message after remove rejected")
			}
			checkIndex(t, x)
			if len(x.gone) != 0 {
				t.Fatalf("tombstone kept after re-add: %v", x.gone)
			}
		})
	}
}

func TestStaleUpdateIgnored(t *testing.T) {
	x := mustIndex(t, 9)
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 2})

	for _, seq := range []uint64{1, 2} {
		ok, err := x.Update(Position{ID: "a", Lat: 41.1, Lng: 29.1, Seq: seq})
		if err != nil || ok {
			t.Fatalf("update at seq %d: ok=%v err=%v, want ignored", seq, ok, err)
		}
	}

	got, _ := x.Nearest(41.0, 29.0, 1, 100)
	if len(got) != 1 || got[0].Lat != 41.0 {
		t.Fatalf("position overwritten by stale update: %+v", got)
	}
}

func TestMoveAcrossCells(t *testing.T) {
	x := mustIndex(t, 9)
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 1})
	mustUpdate(t, x, Position{ID: "a", Lat: 41.05, Lng: 29.05, Seq: 2})

	if got, _ := x.Nearest(41.0, 29.0, 5, 1000); len(got) != 0 {
		t.Fatalf("vehicle still found at old position: %+v", got)
	}
	got, _ := x.Nearest(41.05, 29.05, 5, 1000)
	if len(got) != 1 || got[0].ID != "a" {
		t.Fatalf("vehicle not found at new position: %+v", got)
	}
	if len(x.cells) != 1 {
		t.Fatalf("old cell not released: %d cells", len(x.cells))
	}
	checkIndex(t, x)
}

func TestRemove(t *testing.T) {
	x := mustIndex(t, 9)
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 1})

	if !x.Remove("a") || x.Remove("a") {
		t.Fatal("remove should succeed once")
	}
	if x.Len() != 0 || len(x.cells) != 0 {
		t.Fatalf("index not empty: len=%d cells=%d", x.Len(), len(x.cells))
	}
	if ok, _ := x.Update(Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 1}); ok {
		t.Fatal("removed vehicle re-added with its last seq")
	}
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 2})
	if x.Remove("never-seen") {
		t.Fatal("remove of unknown id succeeded")
	}
	checkIndex(t, x)
}

func TestNearestLimits(t *testing.T) {
	x := mustIndex(t, 9)
	if got, err := x.Nearest(41.0, 29.0, 10, 5000); err != nil || len(got) != 0 {
		t.Fatalf("empty index: %v %v", got, err)
	}

	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 1})
	mustUpdate(t, x, Position{ID: "b", Lat: 41.001, Lng: 29.0, Seq: 1})
	mustUpdate(t, x, Position{ID: "c", Lat: 41.2, Lng: 29.0, Seq: 1})

	got, _ := x.Nearest(41.0, 29.0, 10, 5000)
	if fmt.Sprint(ids(got)) != "[a b]" {
		t.Fatalf("radius not applied: %v", ids(got))
	}
	for _, k := range []int{0, -1} {
		if got, err := x.Nearest(41.0, 29.0, k, 5000); got != nil || err != nil {
			t.Fatalf("k=%d returned %v %v", k, got, err)
		}
	}
}

func TestInvalidInput(t *testing.T) {
	for _, res := range []int{-1, 16} {
		if _, err := New(res); err == nil {
			t.Fatalf("resolution %d accepted", res)
		}
	}
	x := mustIndex(t, 9)
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 1})
	bad := [][2]float64{
		{91, 0}, {-91, 0}, {0, 181}, {0, -181},
		{math.NaN(), 0}, {0, math.NaN()},
		{math.Inf(1), 0}, {0, math.Inf(-1)},
	}
	for _, c := range bad {
		if _, err := x.Update(Position{ID: "a", Lat: c[0], Lng: c[1], Seq: 9}); !errors.Is(err, ErrCoord) {
			t.Fatalf("update %v: err=%v", c, err)
		}
		if _, err := x.Update(Position{ID: "b", Lat: c[0], Lng: c[1], Seq: 9}); !errors.Is(err, ErrCoord) {
			t.Fatalf("update %v: err=%v", c, err)
		}
		if _, err := x.Nearest(c[0], c[1], 10, 1000); !errors.Is(err, ErrCoord) {
			t.Fatalf("nearest %v: err=%v", c, err)
		}
	}
	ps := make([]Position, len(bad))
	for i, c := range bad {
		ps[i] = Position{ID: "a", Lat: c[0], Lng: c[1], Seq: 9}
	}
	if applied, invalid := x.Apply(ps); applied != 0 || invalid != len(bad) {
		t.Fatalf("apply: %d applied, %d invalid", applied, invalid)
	}
	got, _ := x.Nearest(41.0, 29.0, 10, 1000)
	if x.Len() != 1 || len(got) != 1 || got[0].Seq != 1 {
		t.Fatalf("invalid input changed the index: len=%d %+v", x.Len(), got)
	}
	mustUpdate(t, x, Position{ID: "a", Lat: 41.0, Lng: 29.0, Seq: 2})
	checkIndex(t, x)

	for _, rad := range []float64{0, -1, math.Inf(1), math.Inf(-1), math.NaN()} {
		if _, err := x.Nearest(41, 29, 10, rad); !errors.Is(err, ErrRadius) {
			t.Fatalf("radius %v: err=%v", rad, err)
		}
	}
}

func TestConcurrentAccess(t *testing.T) {
	x := mustIndex(t, 9)
	var seq sync.Mutex
	next := uint64(0)
	tick := func() uint64 {
		seq.Lock()
		defer seq.Unlock()
		next++
		return next
	}
	pos := func(r *rand.Rand) Position {
		return Position{
			ID:  fmt.Sprintf("v%d", r.IntN(500)),
			Lat: 41 + r.Float64()*0.1,
			Lng: 29 + r.Float64()*0.1,
			Seq: tick(),
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(4)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 0))
			for i := 0; i < 2000; i++ {
				if _, err := x.Update(pos(r)); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 1))
			for i := 0; i < 100; i++ {
				batch := make([]Position, 20)
				for j := range batch {
					batch[j] = pos(r)
				}
				x.Apply(batch)
			}
		}(w)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 2))
			for i := 0; i < 1000; i++ {
				x.Remove(fmt.Sprintf("v%d", r.IntN(500)))
			}
		}(w)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				got, err := x.Nearest(41.05, 29.05, 10, 3000)
				if err != nil {
					t.Error(err)
					return
				}
				for j := 1; j < len(got); j++ {
					if got[j].Dist < got[j-1].Dist {
						t.Error("unordered result under concurrent writes")
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	checkIndex(t, x)
}

func FuzzNearest(f *testing.F) {
	f.Add(uint64(1), 41.02, 29.0, 10, 9)
	f.Add(uint64(2), 89.999, 179.9, 1, 7)
	f.Add(uint64(3), -0.0001, -179.9999, 50, 10)
	f.Add(uint64(4), 0.0, 0.0, 3, 0)
	f.Add(uint64(5), -89.9, -45.0, 200, 13)
	f.Fuzz(func(t *testing.T, seed uint64, lat, lng float64, k, res int) {
		if !(lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180) {
			t.Skip()
		}
		res = ((res % 16) + 16) % 16
		k = ((k % 300) + 300) % 300
		edge, err := h3.HexagonEdgeLengthAvgM(res)
		if err != nil {
			t.Fatal(err)
		}
		r := rand.New(rand.NewPCG(seed, 99))
		ps := spray(r, 400, lat, lng, 12*edge)
		x := build(t, res, ps)
		verify(t, x, ps, lat, lng, k, 6*edge)
	})
}

func TestGetAndEach(t *testing.T) {
	x := mustIndex(t, 7)
	a := Position{ID: "a", Lat: 41.01, Lng: 29.01, Epoch: 1, Seq: 1}
	b := Position{ID: "b", Lat: 41.0101, Lng: 29.0101, Epoch: 1, Seq: 1}
	far := Position{ID: "far", Lat: 40.5, Lng: 28.5, Epoch: 1, Seq: 1}
	for _, p := range []Position{a, b, far} {
		mustUpdate(t, x, p)
	}
	if _, ok := x.Get("missing"); ok {
		t.Fatal("Get found a missing vehicle")
	}
	got, ok := x.Get("a")
	if !ok || got != a {
		t.Fatalf("Get(a) = %+v, %v", got, ok)
	}
	got.Lat = 0
	if again, _ := x.Get("a"); again.Lat != a.Lat {
		t.Fatal("changing the value returned by Get changed the index")
	}

	cell, err := h3.LatLngToCell(h3.NewLatLng(a.Lat, a.Lng), 7)
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	x.Each(cell, func(p Position) {
		seen = append(seen, p.ID)
		mustUpdate(t, x, Position{ID: p.ID, Lat: 40.5, Lng: 28.5, Epoch: 1, Seq: p.Seq + 1})
		if len(seen) == 1 {
			mustUpdate(t, x, Position{ID: "new", Lat: a.Lat, Lng: a.Lng, Epoch: 1, Seq: 1})
		}
	})
	slices.Sort(seen)
	if !slices.Equal(seen, []string{"a", "b"}) {
		t.Fatalf("Each visited %v, want [a b]", seen)
	}
	var after []string
	x.Each(cell, func(p Position) { after = append(after, p.ID) })
	if !slices.Equal(after, []string{"new"}) {
		t.Fatalf("after moving a and b out, cell holds %v", after)
	}
	x.Each(h3.Cell(0), func(Position) { t.Fatal("Each visited the zero cell") })
	checkIndex(t, x)
}
