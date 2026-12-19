package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/ingest"
	"geofleet/internal/jstest"
	"geofleet/internal/pb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestDecode(t *testing.T) {
	pts, err := decode("_p~iF~ps|U_ulLnnqC_mqNvxq`@", 1e5)
	if err != nil {
		t.Fatal(err)
	}
	want := []LatLng{{38.5, -120.2}, {40.7, -120.95}, {43.252, -126.453}}
	if len(pts) != len(want) {
		t.Fatalf("got %v", pts)
	}
	for i := range want {
		if math.Abs(pts[i].Lat-want[i].Lat) > 1e-9 || math.Abs(pts[i].Lng-want[i].Lng) > 1e-9 {
			t.Fatalf("point %d = %v, want %v", i, pts[i], want[i])
		}
	}
	for _, bad := range []string{"", "_p~iF", "_p~iF~ps|U_", "\x01\x02"} {
		if _, err := decode(bad, 1e5); err == nil {
			t.Errorf("decode(%q) accepted", bad)
		}
	}
	back, err := decode(encode([]LatLng{{41.0123456, 29.0654321}, {41.02, 28.99}}), 1e6)
	if err != nil || back[0] != (LatLng{41.012346, 29.065432}) || back[1] != (LatLng{41.02, 28.99}) {
		t.Fatalf("round trip %v %v", back, err)
	}
}

func TestRoutePos(t *testing.T) {
	r := Route{Pts: []LatLng{{0, 0}, {0, 10}, {10, 10}}, At: []float64{0, 10, 20}}
	cases := []struct {
		t    float64
		want LatLng
	}{
		{-1, LatLng{0, 0}}, {0, LatLng{0, 0}}, {5, LatLng{0, 5}}, {10, LatLng{0, 10}},
		{15, LatLng{5, 10}}, {20, LatLng{10, 10}}, {99, LatLng{10, 10}},
	}
	for _, c := range cases {
		if got := r.Pos(c.t); got != c.want {
			t.Errorf("Pos(%v) = %v, want %v", c.t, got, c.want)
		}
	}
	stop := Route{Pts: []LatLng{{0, 0}, {1, 1}, {1, 1}, {2, 2}}, At: []float64{0, 5, 5, 10}}
	if got := stop.Pos(5); got != (LatLng{1, 1}) {
		t.Fatalf("Pos at a zero-length segment = %v", got)
	}
}

func encode(pts []LatLng) string {
	var b strings.Builder
	var plat, plng int64
	put := func(v int64) {
		u := v << 1
		if v < 0 {
			u = ^u
		}
		for u >= 0x20 {
			b.WriteByte(byte((u&0x1f)|0x20) + 63)
			u >>= 5
		}
		b.WriteByte(byte(u) + 63)
	}
	for _, p := range pts {
		lat, lng := int64(math.Round(p.Lat*1e6)), int64(math.Round(p.Lng*1e6))
		put(lat - plat)
		put(lng - plng)
		plat, plng = lat, lng
	}
	return b.String()
}

func parse(path string) (LatLng, LatLng, error) {
	pair := strings.Split(strings.TrimPrefix(path, "/route/v1/driving/"), ";")
	if len(pair) != 2 {
		return LatLng{}, LatLng{}, fmt.Errorf("path %q", path)
	}
	var out [2]LatLng
	for i, s := range pair {
		ll := strings.Split(s, ",")
		lng, err1 := strconv.ParseFloat(ll[0], 64)
		lat, err2 := strconv.ParseFloat(ll[1], 64)
		if err1 != nil || err2 != nil {
			return LatLng{}, LatLng{}, fmt.Errorf("coord %q", s)
		}
		out[i] = LatLng{lat, lng}
	}
	return out[0], out[1], nil
}

func osrm(t testing.TB, secs float64, down *atomic.Bool) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down != nil && down.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		from, to, err := parse(r.URL.Path)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mid := LatLng{(from.Lat + to.Lat) / 2, (from.Lng + to.Lng) / 2}
		json.NewEncoder(w).Encode(map[string]any{
			"code": "Ok",
			"routes": []any{map[string]any{
				"geometry": encode([]LatLng{from, mid, to}),
				"legs":     []any{map[string]any{"annotation": map[string]any{"duration": []float64{secs / 2, secs / 2}}}},
			}},
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func router(base string) *Router {
	return &Router{Base: base, Client: &http.Client{Timeout: 2 * time.Second}}
}

func TestRouterErrors(t *testing.T) {
	reply := func(status int, body string) *Router {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return router(srv.URL)
	}
	one := `{"code":"Ok","routes":[{"geometry":"%s","legs":[{"annotation":{"duration":%s}}]}]}`
	geom := encode([]LatLng{{41, 29}, {41.01, 29.01}})
	cases := []struct {
		name  string
		r     *Router
		noRte bool
	}{
		{"no route", reply(400, `{"code":"NoRoute","message":"x"}`), true},
		{"no segment", reply(400, `{"code":"NoSegment","message":"x"}`), true},
		{"zero length", reply(200, fmt.Sprintf(one, geom, "[0]")), true},
		{"server error", reply(500, `<html>oops</html>`), false},
		{"bad code", reply(200, `{"code":"TooBig"}`), false},
		{"length mismatch", reply(200, fmt.Sprintf(one, geom, "[1,2]")), false},
		{"no routes", reply(200, `{"code":"Ok","routes":[]}`), false},
		{"refused", router("http://127.0.0.1:1"), false},
	}
	for _, c := range cases {
		_, err := c.r.Route(context.Background(), LatLng{41, 29}, LatLng{41.01, 29.01})
		if err == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if errors.Is(err, ErrNoRoute) != c.noRte {
			t.Errorf("%s: err %v, ErrNoRoute=%v", c.name, err, c.noRte)
		}
	}
	r, err := reply(200, fmt.Sprintf(one, geom, "[12.5]")).Route(context.Background(), LatLng{41, 29}, LatLng{41.01, 29.01})
	if err != nil || r.Duration() != 12.5 || len(r.Pts) != 2 {
		t.Fatalf("valid reply: %+v %v", r, err)
	}
}

func TestRouterReal(t *testing.T) {
	base := os.Getenv("GEOFLEET_OSRM")
	if base == "" {
		t.Skip("GEOFLEET_OSRM not set")
	}
	r, err := router(base).Route(context.Background(), LatLng{41.04, 28.98}, LatLng{41.0, 29.03})
	if err != nil {
		t.Fatal(err)
	}
	if r.Duration() < 60 || len(r.Pts) < 10 {
		t.Fatalf("route of %v s over %d points", r.Duration(), len(r.Pts))
	}
	b := Istanbul
	for _, p := range r.Pts {
		if p.Lat < b.South-0.01 || p.Lat > b.North+0.01 || p.Lng < b.West-0.01 || p.Lng > b.East+0.01 {
			t.Fatalf("route leaves the region at %v", p)
		}
	}
}

func cfg(n int) Config {
	return Config{
		Producer: "t",
		Vehicles: n,
		Interval: 100 * time.Millisecond,
		Speed:    1,
		Box:      Istanbul,
		Seed:     1,
		Workers:  4,
		Backoff:  200 * time.Millisecond,
	}
}

func fleet(t testing.TB, s *jstest.Server, r *Router, c Config, epoch uint64) (*Fleet, func()) {
	nc, _ := s.Connect()
	f, err := New(nc, r, epoch, c, prometheus.NewRegistry(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := f.Run(ctx); err != nil {
			t.Error(err)
		}
	})
	stop := sync.OnceFunc(func() { cancel(); wg.Wait() })
	t.Cleanup(stop)
	return f, stop
}

func reader(t testing.TB, js jetstream.JetStream) jetstream.Consumer {
	c, err := js.CreateOrUpdateConsumer(context.Background(), bus.Stream, jetstream.ConsumerConfig{
		Durable:   "reader",
		AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func drain(t testing.TB, c jetstream.Consumer) []*pb.Position {
	var out []*pb.Position
	for {
		batch, err := c.Fetch(1000, jetstream.FetchMaxWait(300*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for m := range batch.Messages() {
			n++
			var p pb.Position
			if err := proto.Unmarshal(m.Data(), &p); err != nil {
				t.Fatal(err)
			}
			if got, want := m.Headers().Get("Nats-Msg-Id"), fmt.Sprintf("%s:%d:%d", p.VehicleId, p.Epoch, p.Seq); got != want {
				t.Fatalf("Msg-Id %q, want %q", got, want)
			}
			out = append(out, &p)
			m.Ack()
		}
		if n == 0 {
			return out
		}
	}
}

func near(p *pb.Position, a, b LatLng) bool {
	cross := (b.Lat-a.Lat)*(p.Lng-a.Lng) - (b.Lng-a.Lng)*(p.Lat-a.Lat)
	within := p.Lat >= min(a.Lat, b.Lat)-1e-6 && p.Lat <= max(a.Lat, b.Lat)+1e-6
	return math.Abs(cross) < 1e-9 && within
}

func TestFleet(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	c := reader(t, js)
	const n = 200
	srv := osrm(t, 3600, nil)
	f, stop := fleet(t, s, router(srv.URL), cfg(n), 7)
	time.Sleep(1500 * time.Millisecond)
	stop()

	ps := drain(t, c)
	seq := map[string]uint64{}
	first := map[string]*pb.Position{}
	for _, p := range ps {
		if p.Epoch != 7 {
			t.Fatalf("epoch %d, want 7", p.Epoch)
		}
		if p.Seq != seq[p.VehicleId]+1 {
			t.Fatalf("%s seq %d after %d", p.VehicleId, p.Seq, seq[p.VehicleId])
		}
		seq[p.VehicleId] = p.Seq
		if first[p.VehicleId] == nil {
			first[p.VehicleId] = p
		}
		if !geo.Valid(p.Lat, p.Lng) {
			t.Fatalf("invalid position %v", p)
		}
	}
	if len(seq) != n {
		t.Fatalf("%d vehicles published, want %d", len(seq), n)
	}
	if len(ps) < 10*n || len(ps) > 16*n {
		t.Fatalf("%d messages in 1.5 s at %d vehicles every 100 ms", len(ps), n)
	}
	moved := 0
	for _, v := range f.vs {
		if !v.placed || v.route.Pts == nil {
			t.Fatalf("%s has no route", v.id)
		}
		a, b := v.route.Pts[0], v.route.Pts[len(v.route.Pts)-1]
		if p := first[v.id]; !near(p, a, b) {
			t.Fatalf("%s first position %v is not on its route %v → %v", v.id, p, a, b)
		}
		if v.pos != a {
			moved++
		}
	}
	if moved != n {
		t.Fatalf("%d of %d vehicles moved", moved, n)
	}
	if got := int(testutil.ToFloat64(f.m.acked)); got != len(ps) {
		t.Fatalf("acked %d, stream delivered %d", got, len(ps))
	}
	if got := testutil.ToFloat64(f.m.failed); got != 0 {
		t.Fatalf("%v publish errors", got)
	}
}

func TestFleetRoutesEnd(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	reader(t, js)
	srv := osrm(t, 0.2, nil)
	f, stop := fleet(t, s, router(srv.URL), cfg(20), 1)
	time.Sleep(time.Second)
	stop()
	if got := testutil.ToFloat64(f.m.requests); got < 60 {
		t.Fatalf("%v route requests: vehicles did not pick new routes when theirs ended", got)
	}
}

func TestFleetOSRMDown(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	c := reader(t, js)
	var down atomic.Bool
	down.Store(true)
	srv := osrm(t, 3600, &down)
	f, stop := fleet(t, s, router(srv.URL), cfg(10), 1)

	time.Sleep(500 * time.Millisecond)
	if got := testutil.ToFloat64(f.m.sent); got != 0 {
		t.Fatalf("%v positions published without any route", got)
	}
	if got := testutil.ToFloat64(f.m.routeErrs.WithLabelValues("unavailable")); got == 0 {
		t.Fatal("route failures not counted")
	}
	if got := testutil.ToFloat64(f.m.placed); got != 0 {
		t.Fatalf("%v vehicles placed without a route", got)
	}

	down.Store(false)
	jstest.Wait(t, "vehicles to be placed after OSRM recovers", func() bool {
		return testutil.ToFloat64(f.m.placed) == 10
	})
	time.Sleep(300 * time.Millisecond)
	stop()
	if ps := drain(t, c); len(ps) == 0 {
		t.Fatal("nothing published after recovery")
	}
}

func TestRestartOrdering(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	idx, _ := consume(t, js)

	srv := osrm(t, 3600, nil)
	c := cfg(50)
	c.Interval = 20 * time.Millisecond
	e1, err := bus.Epoch(context.Background(), js, c.Producer)
	if err != nil {
		t.Fatal(err)
	}
	_, stop := fleet(t, s, router(srv.URL), c, e1)
	time.Sleep(500 * time.Millisecond)
	stop()

	e2, err := bus.Epoch(context.Background(), js, c.Producer)
	if err != nil {
		t.Fatal(err)
	}
	if e2 <= e1 {
		t.Fatalf("epoch %d after %d", e2, e1)
	}
	f2, stop2 := fleet(t, s, router(srv.URL), c, e2)
	time.Sleep(300 * time.Millisecond)
	stop2()

	late, err := proto.Marshal(&pb.Position{VehicleId: f2.vs[0].id, Lat: 41, Lng: 29, Epoch: e1, Seq: 1 << 40, TimeUnixNano: time.Now().UnixNano()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish(context.Background(), bus.Subject(c.Producer), late); err != nil {
		t.Fatal(err)
	}

	settle(t, js)
	ms, err := idx.Nearest(41.035, 29.0, 1000, 50000)
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != 50 {
		t.Fatalf("%d vehicles in the index, want 50", len(ms))
	}
	for _, m := range ms {
		if m.Epoch != e2 {
			t.Fatalf("%s holds epoch %d seq %d, want epoch %d", m.ID, m.Epoch, m.Seq, e2)
		}
	}
}

func consume(t testing.TB, js jetstream.JetStream) (*geo.Index, *prometheus.Registry) {
	idx, err := geo.New(9)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	g, err := ingest.New(context.Background(), js, idx, ingest.Defaults("ingest"), reg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { g.Run(ctx) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	return idx, reg
}

func settle(t testing.TB, js jetstream.JetStream) {
	cons, err := js.Consumer(context.Background(), bus.Stream, "ingest")
	if err != nil {
		t.Fatal(err)
	}
	jstest.Wait(t, "ingest to drain", func() bool {
		info, err := cons.Info(context.Background())
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	})
}

func metric(t testing.TB, reg *prometheus.Registry, name, label string) float64 {
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var v float64
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.Metric {
			if label == "" || (len(m.Label) > 0 && m.Label[0].GetValue() == label) {
				v += m.GetCounter().GetValue()
			}
		}
	}
	return v
}

func TestFaults(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	idx, reg := consume(t, js)
	c := cfg(100)
	c.Interval = 20 * time.Millisecond
	c.Faults = 0.3
	f, stop := fleet(t, s, router(osrm(t, 3600, nil).URL), c, 1)
	time.Sleep(time.Second)
	stop()
	settle(t, js)

	dup := testutil.ToFloat64(f.m.faults.WithLabelValues("dup"))
	stale := testutil.ToFloat64(f.m.faults.WithLabelValues("stale"))
	bad := testutil.ToFloat64(f.m.faults.WithLabelValues("invalid"))
	if dup == 0 || stale == 0 || bad == 0 {
		t.Fatalf("faults injected: dup %v stale %v invalid %v", dup, stale, bad)
	}
	if got := metric(t, reg, "ingest_messages_rejected_total", "stale"); got != dup+stale {
		t.Fatalf("stale rejections %v, injected %v duplicates and %v stale", got, dup, stale)
	}
	if got := metric(t, reg, "ingest_messages_rejected_total", "coords"); got != bad {
		t.Fatalf("coordinate rejections %v, injected %v", got, bad)
	}
	if got := metric(t, reg, "ingest_messages_dead_total", ""); got != bad {
		t.Fatalf("dead letters %v, injected %v", got, bad)
	}
	sent := testutil.ToFloat64(f.m.sent)
	if got := metric(t, reg, "ingest_messages_received_total", ""); got != sent {
		t.Fatalf("ingest received %v, sim sent %v", got, sent)
	}
	if got := metric(t, reg, "ingest_messages_applied_total", "") + dup + stale + bad; got != sent {
		t.Fatalf("applied + rejected = %v, sent %v", got, sent)
	}
	if idx.Len() != 100 {
		t.Fatalf("Len = %d", idx.Len())
	}
}
