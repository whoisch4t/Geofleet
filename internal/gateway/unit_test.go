package gateway

import (
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/uber/h3-go/v4"

	"geofleet/internal/geo"
)

func ev(name string, left bool) *event { return &event{frag: []byte(name), left: left} }

type named struct {
	*queue
	es map[string]*entry
}

func testQueue(limit int) named { return named{newQueue(limit), map[string]*entry{}} }

func (q named) put(id string, ev *event, now time.Time) outcome {
	if q.es[id] == nil {
		q.es[id] = &entry{t: &track{id: id}}
	}
	return q.queue.put(q.es[id], ev, now)
}

func TestQueueLeaving(t *testing.T) {
	now := time.Now()
	q := testQueue(2)
	q.put("a", ev("a1", false), now)
	if q.leaving(&track{id: "a"}) != nil {
		t.Fatal("a position is listed as leaving")
	}
	q.put("a", ev("aL", true), now)
	if q.leaving(&track{id: "a"}) != q.es["a"] {
		t.Fatal("queued left not found")
	}
	q.put("a", ev("a2", false), now)
	if q.leaving(&track{id: "a"}) != nil {
		t.Fatal("a position after left is still listed as leaving")
	}
	q.put("a", ev("aL", true), now)
	if _, items, _ := q.take(nil, 9); len(items) != 1 || !items[0].left {
		t.Fatalf("took %v", items)
	}
	if q.leaving(&track{id: "a"}) != nil || q.size() != 0 {
		t.Fatal("a sent left is still listed")
	}
}

func TestQueueRules(t *testing.T) {
	now := time.Now()
	q := testQueue(3)
	if q.put("a", ev("a1", false), now) != queued || q.put("b", ev("b1", false), now) != queued {
		t.Fatal("first puts not queued")
	}
	if q.put("a", ev("a2", false), now) != coalesced {
		t.Fatal("second position of a not coalesced")
	}
	if q.put("b", ev("bL", true), now) != coalesced {
		t.Fatal("left after position not coalesced")
	}
	if q.put("c", ev("c1", false), now) != queued {
		t.Fatal("c not queued")
	}
	if q.put("d", ev("d1", false), now) != dropped {
		t.Fatal("position past capacity not dropped")
	}
	if q.put("e", ev("eL", true), now) != queued {
		t.Fatal("left past capacity was not queued")
	}
	if !q.stalled(now.Add(2*time.Second), time.Second) || q.stalled(now.Add(500*time.Millisecond), time.Second) {
		t.Fatal("stall detection")
	}
	q.put("c", ev("cL", true), now)
	q.put("c", ev("c2", false), now)

	_, items, lost := q.take(nil, 10)
	var got []string
	for _, it := range items {
		got = append(got, it.id+"="+string(it.frag))
		if it.left != strings.HasSuffix(string(it.frag), "L") {
			t.Fatalf("%s has left=%v", it.id, it.left)
		}
	}
	if strings.Join(got, " ") != "a=a2 b=bL c=c2 e=eL" {
		t.Fatalf("taken %v", got)
	}
	if lost != 1 {
		t.Fatalf("dropped %d, want 1", lost)
	}
	if q.stalled(now.Add(time.Hour), time.Second) {
		t.Fatal("still stalled after the queue drained")
	}
	if _, items, lost := q.take(nil, 10); len(items) != 0 || lost != 0 {
		t.Fatalf("second take %v %d", items, lost)
	}
}

func TestQueueOrderAndCompaction(t *testing.T) {
	q := testQueue(1 << 20)
	now := time.Now()
	next := 0
	var want []int
	for round := range 50 {
		for range 100 + round {
			q.put(strings.Repeat("x", next%7)+string(rune('a'+next%26))+string(rune(next)), ev("p", false), now)
			want = append(want, next)
			next++
		}
		_, items, _ := q.take(nil, 70)
		if len(items) != 70 {
			t.Fatalf("round %d took %d", round, len(items))
		}
		want = want[70:]
	}
	_, items, _ := q.take(nil, 1<<20)
	if len(items) != len(want) || q.size() != 0 {
		t.Fatalf("left %d items, want %d, size %d", len(items), len(want), q.size())
	}
}

func TestQueueControlLimit(t *testing.T) {
	q := newQueue(1)
	for i := range ctrlMax {
		if !q.control(reply{Type: "pong"}, ctrlMax) {
			t.Fatalf("control %d refused", i)
		}
	}
	if q.control(reply{Type: "pong"}, ctrlMax) {
		t.Fatal("control past the limit accepted")
	}
	ctrl, _, _ := q.take(nil, 1)
	if len(ctrl) != ctrlMax {
		t.Fatalf("took %d control replies", len(ctrl))
	}
}

func TestCover(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		lat, lng := 40.9+r.Float64()*0.3, 28.8+r.Float64()*0.4
		h, w := math.Pow(10, -4+r.Float64()*3.3), math.Pow(10, -4+r.Float64()*3.3)
		box := Box{South: lat, West: lng, North: lat + h, East: lng + w}
		cells, err := cover(box, 7, 5000)
		if err != nil {
			t.Fatalf("%+v: %v", box, err)
		}
		in := map[h3.Cell]bool{}
		for _, c := range cells {
			in[c] = true
		}
		for k := range 200 {
			var p [2]float64
			switch k {
			case 0:
				p = [2]float64{box.South, box.West}
			case 1:
				p = [2]float64{box.North, box.East}
			default:
				p = [2]float64{box.South + r.Float64()*h, box.West + r.Float64()*w}
			}
			c, err := h3.LatLngToCell(h3.NewLatLng(p[0], p[1]), 7)
			if err != nil {
				t.Fatal(err)
			}
			if !in[c] {
				t.Fatalf("point %v of box %+v is in cell %v, not in its %d-cell cover", p, box, c, len(cells))
			}
		}
	}
}

func TestCoverLimits(t *testing.T) {
	bad := []Box{
		{South: 41, West: 29, North: 41, East: 29.1},
		{South: 41.1, West: 29, North: 41, East: 29.1},
		{South: 41, West: 179, North: 41.1, East: -179},
		{South: -91, West: 29, North: 41, East: 29.1},
		{South: 41, West: 29, North: 41.1, East: 181},
		{South: math.NaN(), West: 29, North: 41.1, East: 29.1},
		{South: 41, West: math.Inf(-1), North: 41.1, East: 29.1},
	}
	for _, b := range bad {
		if _, err := cover(b, 7, 2000); !errors.Is(err, errInvalid) {
			t.Errorf("%+v: err %v, want invalid", b, err)
		}
	}
	if _, err := cover(Box{South: 30, West: 20, North: 50, East: 40}, 7, 2000); !errors.Is(err, errTooLarge) {
		t.Fatalf("20°×20° box: err %v, want too large", err)
	}
	if _, err := cover(Box{South: -90, West: -180, North: 90, East: 180}, 7, 2000); !errors.Is(err, errTooLarge) {
		t.Fatalf("whole world: err %v, want too large", err)
	}
	cells, err := cover(Box{South: 40.97, West: 28.90, North: 41.10, East: 29.10}, 7, 2000)
	if err != nil || len(cells) == 0 || len(cells) > 2000 {
		t.Fatalf("Istanbul region: %d cells, %v", len(cells), err)
	}
}

func TestFrameFitsLimit(t *testing.T) {
	worst := strings.Repeat("<", 128)
	p := geo.Position{ID: worst, Lat: -89.123456789012345, Lng: -179.12345678901234, Epoch: math.MaxUint64, Seq: math.MaxUint64, Time: time.Unix(0, math.MaxInt64)}
	if f := posFrag(p); len(f) > 1024 {
		t.Fatalf("one entry is %d bytes", len(f))
	}
	for _, id := range []string{"a", strings.Repeat("x", 128), worst} {
		p.ID = id
		items := make([]item, 1000)
		for i := range items {
			items[i] = item{id: id, event: &event{frag: posFrag(p)}}
		}
		total := 0
		for len(items) > 0 {
			b, n := pack(nil, items, math.MaxUint64, math.MaxInt64, math.MaxInt32)
			if n == 0 || n > frameMax || len(b) > frameLimit {
				t.Fatalf("id of %d bytes: frame of %d entries, %d bytes", len(id), n, len(b))
			}
			var m struct {
				Vehicles []struct {
					ID   string  `json:"id"`
					Lat  float64 `json:"lat"`
					Vseq uint64  `json:"vseq"`
				} `json:"vehicles"`
			}
			if err := json.Unmarshal(b, &m); err != nil {
				t.Fatal(err)
			}
			if len(m.Vehicles) != n || m.Vehicles[0].ID != id || m.Vehicles[0].Lat != p.Lat || m.Vehicles[0].Vseq != p.Seq {
				t.Fatalf("decoded %+v", m.Vehicles[0])
			}
			items = items[n:]
			total += n
		}
		if total != 1000 {
			t.Fatalf("packed %d of 1000", total)
		}
	}
	var l struct {
		ID   string `json:"id"`
		Left bool   `json:"left"`
	}
	if err := json.Unmarshal(leftFrag(worst), &l); err != nil || l.ID != worst || !l.Left {
		t.Fatalf("left %+v %v", l, err)
	}
}

func TestParseTokens(t *testing.T) {
	m, err := ParseTokens("alice:0123456789abcdef, bob:fedcba9876543210")
	if err != nil || m["0123456789abcdef"] != "alice" || m["fedcba9876543210"] != "bob" {
		t.Fatalf("%v %v", m, err)
	}
	for _, bad := range []string{"", "alice", "alice:short", ":0123456789abcdef", "a:0123456789abcdef,b:0123456789abcdef", "a:0123456789 abcdef"} {
		if _, err := ParseTokens(bad); err == nil {
			t.Errorf("ParseTokens(%q) accepted", bad)
		}
	}
}

func TestGroup(t *testing.T) {
	s := &group{at: map[*client]int{}}
	cs := make([]*client, 5)
	for i := range cs {
		cs[i] = &client{}
		s.set(cs[i], Box{South: float64(i)})
	}
	s.set(cs[2], Box{South: 20})
	s.del(cs[0])
	s.del(cs[0])
	s.del(cs[3])
	want := map[*client]float64{cs[1]: 1, cs[2]: 20, cs[4]: 4}
	if len(s.cs) != 3 || len(s.boxes) != 3 || len(s.at) != 3 {
		t.Fatalf("sizes %d %d %d", len(s.cs), len(s.boxes), len(s.at))
	}
	for i, c := range s.cs {
		if s.at[c] != i || s.boxes[i].South != want[c] {
			t.Fatalf("slot %d: index %d box %v want %v", i, s.at[c], s.boxes[i].South, want[c])
		}
	}
}
