package geo

import (
	"container/heap"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/uber/h3-go/v4"
)

var (
	ErrCoord  = errors.New("geo: coordinate out of range")
	ErrRadius = errors.New("geo: radius must be positive and finite")
)

const (
	earthRadius = 6371008.8
	rad         = math.Pi / 180
	batchMax    = 256
	boundMargin = 0.001
	radiusTol   = 1e-9
	trigger     = 0.9
)

type Position struct {
	ID    string
	Lat   float64
	Lng   float64
	Epoch uint64
	Seq   uint64
	Time  time.Time
}

type mark struct {
	epoch, seq uint64
}

func (p Position) mark() mark { return mark{p.Epoch, p.Seq} }

func (m mark) after(o mark) bool {
	return m.epoch > o.epoch || (m.epoch == o.epoch && m.seq > o.seq)
}

type Match struct {
	Position
	Dist float64
}

type slot struct {
	cell h3.Cell
	i    int
}

type Index struct {
	mu    sync.RWMutex
	res   int
	cells map[h3.Cell][]Position
	byID  map[string]slot
	gone  map[string]mark
}

func New(res int) (*Index, error) {
	if res < 0 || res > h3.MaxResolution {
		return nil, fmt.Errorf("geo: resolution %d out of range", res)
	}
	return &Index{
		res:   res,
		cells: make(map[h3.Cell][]Position),
		byID:  make(map[string]slot),
		gone:  make(map[string]mark),
	}, nil
}

func (x *Index) Update(p Position) (bool, error) {
	cell, err := x.cellOf(p.Lat, p.Lng)
	if err != nil {
		return false, err
	}

	x.mu.Lock()
	defer x.mu.Unlock()
	return x.put(p, cell), nil
}

func (x *Index) Apply(ps []Position) (applied, invalid int) {
	var cells [batchMax]h3.Cell
	for len(ps) > 0 {
		chunk := ps[:min(len(ps), batchMax)]
		ps = ps[len(chunk):]
		for i, p := range chunk {
			c, err := x.cellOf(p.Lat, p.Lng)
			if err != nil {
				invalid++
			}
			cells[i] = c
		}

		x.mu.Lock()
		for i, p := range chunk {
			if cells[i] != 0 && x.put(p, cells[i]) {
				applied++
			}
		}
		x.mu.Unlock()
	}
	return applied, invalid
}

func (x *Index) put(p Position, cell h3.Cell) bool {
	old, ok := x.byID[p.ID]
	if ok {
		if !p.mark().after(x.cells[old.cell][old.i].mark()) {
			return false
		}
		if old.cell == cell {
			x.cells[cell][old.i] = p
			return true
		}
		x.drop(old)
	} else if m, dead := x.gone[p.ID]; dead {
		if !p.mark().after(m) {
			return false
		}
		delete(x.gone, p.ID)
	}
	x.cells[cell] = append(x.cells[cell], p)
	x.byID[p.ID] = slot{cell: cell, i: len(x.cells[cell]) - 1}
	return true
}

func (x *Index) Remove(id string) bool {
	x.mu.Lock()
	defer x.mu.Unlock()

	s, ok := x.byID[id]
	if !ok {
		return false
	}
	x.gone[id] = x.cells[s.cell][s.i].mark()
	x.drop(s)
	delete(x.byID, id)
	return true
}

func (x *Index) Get(id string) (Position, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	s, ok := x.byID[id]
	if !ok {
		return Position{}, false
	}
	return x.cells[s.cell][s.i], true
}

func (x *Index) Each(cell h3.Cell, fn func(Position)) {
	x.mu.RLock()
	ps := slices.Clone(x.cells[cell])
	x.mu.RUnlock()
	for _, p := range ps {
		fn(p)
	}
}

func (x *Index) Len() int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return len(x.byID)
}

func (x *Index) Nearest(lat, lng float64, k int, radius float64) ([]Match, error) {
	if radius <= 0 || math.IsInf(radius, 0) || math.IsNaN(radius) {
		return nil, ErrRadius
	}
	origin, err := x.cellOf(lat, lng)
	if err != nil {
		return nil, err
	}
	if k <= 0 {
		return nil, nil
	}
	edge, err := minEdge(origin)
	if err != nil {
		return nil, err
	}

	x.mu.RLock()
	defer x.mu.RUnlock()

	q := at(lat, lng)
	qv := unit(lat, lng)
	limit := havOf(radius)
	lo, hi := limit*(1-radiusTol), limit*(1+radiusTol)
	best := make(worst, 0, min(k, 64))
	ring := []h3.Cell{origin}
	for r := 0; len(ring) > 0; r++ {
		next, err := origin.GridRing(r + 1)
		if err != nil {
			return nil, err
		}
		for _, c := range ring {
			for _, p := range x.cells[c] {
				h := q.hav(p.Lat, p.Lng)
				if h > hi || (h > lo && meters(h) > radius) {
					continue
				}
				m := Match{Position: p, Dist: h}
				if len(best) < k {
					heap.Push(&best, m)
				} else if closer(m, best[0]) {
					best[0] = m
					heap.Fix(&best, 0)
				}
			}
		}

		need := radius
		if len(best) == k {
			need = meters(best[0].Dist)
		}
		ring = next
		if (1.5*float64(r+1)-2)*edge*trigger < need {
			continue
		}
		lb, err := ringBound(qv, next)
		if err != nil {
			return nil, err
		}
		if lb > need {
			break
		}
	}

	out := []Match(best)
	sortMatches(out)
	for i := range out {
		out[i].Dist = meters(out[i].Dist)
	}
	return out, nil
}

func ringBound(q vec, ring []h3.Cell) (float64, error) {
	shortest := math.Inf(1)
	for _, c := range ring {
		b, err := c.Boundary()
		if err != nil {
			return 0, err
		}
		prev := unit(b[len(b)-1].Lat, b[len(b)-1].Lng)
		for _, v := range b {
			cur := unit(v.Lat, v.Lng)
			shortest = math.Min(shortest, chord2(q, prev, cur))
			prev = cur
		}
	}
	return 2*math.Asin(math.Min(1, math.Sqrt(shortest)/2))*earthRadius - boundMargin, nil
}

type worst []Match

func (w worst) Len() int           { return len(w) }
func (w worst) Less(i, j int) bool { return closer(w[j], w[i]) }
func (w worst) Swap(i, j int)      { w[i], w[j] = w[j], w[i] }
func (w *worst) Push(v any)        { *w = append(*w, v.(Match)) }
func (w *worst) Pop() any {
	old := *w
	m := old[len(old)-1]
	*w = old[:len(old)-1]
	return m
}

func closer(a, b Match) bool {
	if a.Dist != b.Dist {
		return a.Dist < b.Dist
	}
	return a.ID < b.ID
}

func Valid(lat, lng float64) bool {
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}

func (x *Index) cellOf(lat, lng float64) (h3.Cell, error) {
	if !Valid(lat, lng) {
		return 0, ErrCoord
	}
	return h3.LatLngToCell(h3.NewLatLng(lat, lng), x.res)
}

func (x *Index) drop(s slot) {
	ps := x.cells[s.cell]
	last := len(ps) - 1
	if s.i != last {
		ps[s.i] = ps[last]
		x.byID[ps[s.i].ID] = s
	}
	ps[last] = Position{}
	if last == 0 {
		delete(x.cells, s.cell)
		return
	}
	x.cells[s.cell] = ps[:last]
}

func minEdge(c h3.Cell) (float64, error) {
	b, err := c.Boundary()
	if err != nil {
		return 0, err
	}
	shortest := math.Inf(1)
	for i := range b {
		a, z := b[i], b[(i+1)%len(b)]
		if d := distance(a.Lat, a.Lng, z.Lat, z.Lng); d < shortest {
			shortest = d
		}
	}
	return shortest, nil
}

func sortMatches(m []Match) {
	sort.Slice(m, func(i, j int) bool { return closer(m[i], m[j]) })
}

type probe struct {
	lat, lng, cos float64
}

func at(lat, lng float64) probe {
	return probe{lat: lat, lng: lng, cos: math.Cos(lat * rad)}
}

func (q probe) hav(lat, lng float64) float64 {
	sLat := math.Sin((lat - q.lat) * rad / 2)
	sLng := math.Sin((lng - q.lng) * rad / 2)
	return sLat*sLat + q.cos*math.Cos(lat*rad)*sLng*sLng
}

func havOf(m float64) float64 {
	s := math.Sin(math.Min(m/(2*earthRadius), math.Pi/2))
	return s * s
}

func meters(h float64) float64 {
	return 2 * earthRadius * math.Asin(math.Min(1, math.Sqrt(h)))
}

func distance(lat1, lng1, lat2, lng2 float64) float64 {
	return meters(at(lat1, lng1).hav(lat2, lng2))
}

type vec [3]float64

func unit(lat, lng float64) vec {
	sLat, cLat := math.Sincos(lat * rad)
	sLng, cLng := math.Sincos(lng * rad)
	return vec{cLat * cLng, cLat * sLng, sLat}
}

func (a vec) dot(b vec) float64 { return a[0]*b[0] + a[1]*b[1] + a[2]*b[2] }

func (a vec) cross(b vec) vec {
	return vec{a[1]*b[2] - a[2]*b[1], a[2]*b[0] - a[0]*b[2], a[0]*b[1] - a[1]*b[0]}
}

func (a vec) norm() float64 { return math.Sqrt(a.dot(a)) }

func (a vec) sub(b vec) vec { return vec{a[0] - b[0], a[1] - b[1], a[2] - b[2]} }

func chord2(p, a, b vec) float64 {
	n := a.cross(b)
	if l := n.norm(); l != 0 {
		n = vec{n[0] / l, n[1] / l, n[2] / l}
		s := p.dot(n)
		c := vec{p[0] - s*n[0], p[1] - s*n[1], p[2] - s*n[2]}
		if a.cross(c).dot(n) >= 0 && c.cross(b).dot(n) >= 0 {
			return 2 * s * s / (1 + math.Sqrt(math.Max(0, 1-s*s)))
		}
	}
	da, db := p.sub(a), p.sub(b)
	return math.Min(da.dot(da), db.dot(db))
}
