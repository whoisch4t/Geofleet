package geo

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uber/h3-go/v4"
)

const refRadius = 6371008.8

type rv [3]float64

func toRV(lat, lng float64) rv {
	la, ln := lat*math.Pi/180, lng*math.Pi/180
	return rv{math.Cos(la) * math.Cos(ln), math.Cos(la) * math.Sin(ln), math.Sin(la)}
}

func (a rv) latLng() (float64, float64) {
	return math.Atan2(a[2], math.Hypot(a[0], a[1])) * 180 / math.Pi, math.Atan2(a[1], a[0]) * 180 / math.Pi
}

func refDist(lat1, lng1, lat2, lng2 float64) float64 {
	a, b := toRV(lat1, lng1), toRV(lat2, lng2)
	c := rv{a[1]*b[2] - a[2]*b[1], a[2]*b[0] - a[0]*b[2], a[0]*b[1] - a[1]*b[0]}
	return refRadius * math.Atan2(math.Sqrt(c[0]*c[0]+c[1]*c[1]+c[2]*c[2]), a[0]*b[0]+a[1]*b[1]+a[2]*b[2])
}

func distTol(d float64) float64 { return 1e-3 + 1e-8*d }

func around(r *rand.Rand, lat, lng, maxDist float64) (float64, float64) {
	q := toRV(lat, lng)
	e := rv{0, 0, 1}
	if math.Abs(q[2]) > 0.9 {
		e = rv{1, 0, 0}
	}
	x := rv{e[1]*q[2] - e[2]*q[1], e[2]*q[0] - e[0]*q[2], e[0]*q[1] - e[1]*q[0]}
	n := math.Sqrt(x[0]*x[0] + x[1]*x[1] + x[2]*x[2])
	x = rv{x[0] / n, x[1] / n, x[2] / n}
	y := rv{q[1]*x[2] - q[2]*x[1], q[2]*x[0] - q[0]*x[2], q[0]*x[1] - q[1]*x[0]}
	phi := r.Float64() * 2 * math.Pi
	theta := math.Min(math.Pi, maxDist/refRadius*math.Sqrt(r.Float64()))
	d := rv{}
	for i := range d {
		d[i] = q[i]*math.Cos(theta) + (x[i]*math.Cos(phi)+y[i]*math.Sin(phi))*math.Sin(theta)
	}
	return d.latLng()
}

func globe(r *rand.Rand) (float64, float64) {
	return math.Asin(r.Float64()*2-1) * 180 / math.Pi, r.Float64()*360 - 180
}

func expectNearest(t *testing.T, got []Match, all []Position, lat, lng float64, k int, radius float64) {
	t.Helper()
	type cand struct {
		id string
		d  float64
	}
	ref := make(map[string]float64, len(all))
	var in []cand
	for _, p := range all {
		d := refDist(lat, lng, p.Lat, p.Lng)
		ref[p.ID] = d
		if d <= radius+distTol(radius) {
			in = append(in, cand{p.ID, d})
		}
	}
	slices.SortFunc(in, func(a, b cand) int { return cmpFloat(a.d, b.d) })

	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("query (%.7f,%.7f) k=%d radius=%g: %s\n got %v", lat, lng, k, radius, fmt.Sprintf(format, args...), got)
	}
	if len(got) > k {
		fail("returned %d > k", len(got))
	}
	seen := map[string]bool{}
	for i, m := range got {
		if seen[m.ID] {
			fail("duplicate %s", m.ID)
		}
		seen[m.ID] = true
		d, ok := ref[m.ID]
		if !ok {
			fail("unknown vehicle %s", m.ID)
		}
		if math.Abs(m.Dist-d) > distTol(d) {
			fail("%s: Dist %.9f, reference %.9f", m.ID, m.Dist, d)
		}
		if m.Dist > radius {
			fail("%s: Dist %.9f beyond radius", m.ID, m.Dist)
		}
		if i > 0 && (m.Dist < got[i-1].Dist || (m.Dist == got[i-1].Dist && m.ID < got[i-1].ID)) {
			fail("not ordered at %d", i)
		}
	}

	edge := radius - distTol(radius)
	if len(got) == k {
		edge = got[k-1].Dist - distTol(got[k-1].Dist)
	}
	for _, c := range in {
		if c.d < edge && !seen[c.id] {
			fail("missed %s at %.9f", c.id, c.d)
		}
	}
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func checkIndex(t *testing.T, x *Index) {
	t.Helper()
	x.mu.RLock()
	defer x.mu.RUnlock()
	n := 0
	for cell, ps := range x.cells {
		if len(ps) == 0 {
			t.Fatalf("empty slice kept for cell %v", cell)
		}
		for i, p := range ps {
			n++
			s, ok := x.byID[p.ID]
			if !ok || s.cell != cell || s.i != i {
				t.Fatalf("%s at %v[%d] but byID says %+v (ok=%v)", p.ID, cell, i, s, ok)
			}
			want, err := h3.LatLngToCell(h3.NewLatLng(p.Lat, p.Lng), x.res)
			if err != nil || want != cell {
				t.Fatalf("%s stored in %v, belongs to %v", p.ID, cell, want)
			}
			if _, dead := x.gone[p.ID]; dead {
				t.Fatalf("%s is both live and tombstoned", p.ID)
			}
		}
	}
	if n != len(x.byID) {
		t.Fatalf("%d positions in cells, %d in byID", n, len(x.byID))
	}
}

func edgeArcs(t *testing.T) [][2]rv {
	t.Helper()
	pents, err := h3.Pentagons(0)
	if err != nil {
		t.Fatal(err)
	}
	var vs []rv
	for _, p := range pents {
		c, _ := p.LatLng()
		vs = append(vs, toRV(c.Lat, c.Lng))
	}
	var arcs [][2]rv
	for i := range vs {
		for j := i + 1; j < len(vs); j++ {
			if vs[i][0]*vs[j][0]+vs[i][1]*vs[j][1]+vs[i][2]*vs[j][2] > 0.4 {
				arcs = append(arcs, [2]rv{vs[i], vs[j]})
			}
		}
	}
	if len(arcs) != 30 {
		t.Fatalf("expected 30 icosahedron edges, got %d", len(arcs))
	}
	return arcs
}

func onArc(r *rand.Rand, a [2]rv) (float64, float64) {
	f := r.Float64()
	p := rv{}
	for i := range p {
		p[i] = a[0][i]*(1-f) + a[1][i]*f
	}
	return p.latLng()
}

func TestRingBoundIsLowerBound(t *testing.T) {
	arcs := edgeArcs(t)
	for _, res := range []int{0, 1, 2, 4, 5, 8, 9, 10, 11, 14, 15} {
		t.Run(fmt.Sprintf("res=%d", res), func(t *testing.T) {
			r := rand.New(rand.NewPCG(21, uint64(res)))
			edge, err := h3.HexagonEdgeLengthAvgM(res)
			if err != nil {
				t.Fatal(err)
			}
			pents, err := h3.Pentagons(res)
			if err != nil {
				t.Fatal(err)
			}
			for trial := 0; trial < 120; trial++ {
				var lat, lng float64
				switch trial % 3 {
				case 0:
					lat, lng = globe(r)
				case 1:
					c, _ := pents[r.IntN(len(pents))].LatLng()
					lat, lng = around(r, c.Lat, c.Lng, 3*edge)
				default:
					lat, lng = onArc(r, arcs[r.IntN(len(arcs))])
					lat, lng = around(r, lat, lng, 2*edge)
				}
				origin, err := h3.LatLngToCell(h3.NewLatLng(lat, lng), res)
				if err != nil {
					t.Fatal(err)
				}
				for ringN := 0; ringN <= 3; ringN++ {
					disk, err := origin.GridDisk(ringN)
					if err != nil {
						t.Fatal(err)
					}
					outer, err := origin.GridRing(ringN + 1)
					if err != nil {
						t.Fatal(err)
					}
					lb, err := ringBound(unit(lat, lng), outer)
					if err != nil {
						t.Fatal(err)
					}
					for s := 0; s < 300; s++ {
						pLat, pLng := around(r, lat, lng, float64(ringN+3)*2*edge)
						c, err := h3.LatLngToCell(h3.NewLatLng(pLat, pLng), res)
						if err != nil {
							t.Fatal(err)
						}
						if slices.Contains(disk, c) {
							continue
						}
						if d := refDist(lat, lng, pLat, pLng); d < lb {
							t.Fatalf("q=(%.9f,%.9f) ring %d: point (%.9f,%.9f) outside disk at %.6f m, bound %.6f m",
								lat, lng, ringN, pLat, pLng, d, lb)
						}
					}
				}
			}
		})
	}
}

func (a rv) dot(b rv) float64 { return a[0]*b[0] + a[1]*b[1] + a[2]*b[2] }

func (a rv) cross(b rv) rv {
	return rv{a[1]*b[2] - a[2]*b[1], a[2]*b[0] - a[0]*b[2], a[0]*b[1] - a[1]*b[0]}
}

func (a rv) unit() rv {
	n := math.Sqrt(a.dot(a))
	return rv{a[0] / n, a[1] / n, a[2] / n}
}

func closestOnRing(q rv, ring []h3.Cell) (rv, float64) {
	best, bestD := rv{}, math.Inf(1)
	try := func(p rv) {
		if d := math.Atan2(math.Sqrt(q.cross(p).dot(q.cross(p))), q.dot(p)); d < bestD {
			best, bestD = p, d
		}
	}
	for _, c := range ring {
		b, _ := c.Boundary()
		for i := range b {
			a, z := toRV(b[i].Lat, b[i].Lng), toRV(b[(i+1)%len(b)].Lat, b[(i+1)%len(b)].Lng)
			try(a)
			n := a.cross(z).unit()
			s := q.dot(n)
			foot := rv{q[0] - s*n[0], q[1] - s*n[1], q[2] - s*n[2]}.unit()
			if a.cross(foot).dot(n) >= 0 && foot.cross(z).dot(n) >= 0 {
				try(foot)
			}
		}
	}
	return best, bestD * refRadius
}

func toward(q, p rv, dist float64) rv {
	c := q.dot(p)
	t := rv{p[0] - c*q[0], p[1] - c*q[1], p[2] - c*q[2]}.unit()
	th := dist / refRadius
	return rv{q[0]*math.Cos(th) + t[0]*math.Sin(th), q[1]*math.Cos(th) + t[1]*math.Sin(th), q[2]*math.Cos(th) + t[2]*math.Sin(th)}
}

func TestNearestWhereHeuristicFails(t *testing.T) {
	const res = 10
	arcs := edgeArcs(t)
	edgeAvg, _ := h3.HexagonEdgeLengthAvgM(res)
	pents, err := h3.Pentagons(res)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(31, res))
	found, candidates, outsideOK := 0, 0, 0
	for trial := 0; trial < 30000 && found < 5; trial++ {
		var lat, lng float64
		switch trial % 3 {
		case 0:
			lat, lng = globe(r)
		case 1:
			c, _ := pents[r.IntN(len(pents))].LatLng()
			lat, lng = c.Lat, c.Lng
		default:
			lat, lng = onArc(r, arcs[r.IntN(len(arcs))])
		}
		lat, lng = around(r, lat, lng, 3*edgeAvg)
		origin, err := h3.LatLngToCell(h3.NewLatLng(lat, lng), res)
		if err != nil {
			t.Fatal(err)
		}
		e, err := minEdge(origin)
		if err != nil {
			t.Fatal(err)
		}
		for ringN := 1; ringN <= 4; ringN++ {
			guess := (1.5*float64(ringN+1) - 2) * e * 0.9
			outer, _ := origin.GridRing(ringN + 1)
			disk, _ := origin.GridDisk(ringN)
			q := toRV(lat, lng)
			foot, exact := closestOnRing(q, outer)
			if guess-exact < 4 {
				continue
			}
			candidates++
			outLat, outLng := toward(q, foot, exact+1).latLng()
			oc, _ := h3.LatLngToCell(h3.NewLatLng(outLat, outLng), res)
			if slices.Contains(disk, oc) {
				continue
			}
			outsideOK++
			inDist := (exact + 2 + guess) / 2
			for try := 0; try < 2000; try++ {
				inLat, inLng := around(r, lat, lng, inDist)
				if d := refDist(lat, lng, inLat, inLng); math.Abs(d-inDist) > inDist*0.02 {
					continue
				}
				ic, _ := h3.LatLngToCell(h3.NewLatLng(inLat, inLng), res)
				if !slices.Contains(disk, ic) {
					continue
				}
				ps := []Position{
					{ID: "inside", Lat: inLat, Lng: inLng, Seq: 1},
					{ID: "outside", Lat: outLat, Lng: outLng, Seq: 1},
				}
				x := build(t, res, ps)
				got := verify(t, x, ps, lat, lng, 1, 10*edgeAvg)
				if len(got) != 1 || got[0].ID != "outside" {
					t.Fatalf("q=(%.9f,%.9f) ring %d: got %v, want the vehicle just outside the disk", lat, lng, ringN, got)
				}
				found++
				break
			}
		}
	}
	if found == 0 {
		t.Fatalf("no case built: %d candidates, %d with a valid outside point", candidates, outsideOK)
	}
	t.Logf("checked %d cases where the old heuristic would stop too early", found)
}
