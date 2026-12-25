package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/ingest"
	"geofleet/internal/jstest"
	"geofleet/internal/pb"
)

const tok = "0123456789abcdef"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

var (
	boxA = Box{South: 41.00, West: 29.00, North: 41.01, East: 29.01}
	boxB = Box{South: 41.05, West: 29.05, North: 41.06, East: 29.06}
	boxC = Box{South: 40.99, West: 28.99, North: 41.07, East: 29.07}
)

type rig struct {
	t   *testing.T
	srv *jstest.Server
	js  jetstream.JetStream
	g   *Gateway
	reg *prometheus.Registry
	url string
	end func()
}

func testConfig() Config {
	c := Defaults()
	c.Tokens = map[string]string{tok: "dev"}
	return c
}

func setup(t *testing.T) (*jstest.Server, jetstream.JetStream) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	return s, js
}

func consumers(t *testing.T, js jetstream.JetStream) int {
	st, err := js.Stream(context.Background(), bus.Stream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Consumers
}

func launch(t *testing.T, s *jstest.Server, js jetstream.JetStream, natsURL string, cfg Config) *rig {
	t.Helper()
	nc, err := nats.Connect(natsURL, nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	before := consumers(t, js)
	reg := prometheus.NewRegistry()
	g, err := New(nc, cfg, reg, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := g.Run(ctx); err != nil {
			t.Error(err)
		}
	})
	jstest.Wait(t, "gateway consumer", func() bool { return consumers(t, js) > before })
	hs := httptest.NewServer(g)
	r := &rig{t: t, srv: s, js: js, g: g, reg: reg, url: "ws" + strings.TrimPrefix(hs.URL, "http")}
	r.end = sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		hs.Close()
		nc.Close()
	})
	t.Cleanup(r.end)
	return r
}

func start(t *testing.T, cfg Config) *rig {
	s, js := setup(t)
	return launch(t, s, js, s.URL(), cfg)
}

func (r *rig) pub(id string, lat, lng float64, epoch, seq uint64) {
	r.t.Helper()
	b, err := proto.Marshal(&pb.Position{VehicleId: id, Lat: lat, Lng: lng, Epoch: epoch, Seq: seq, TimeUnixNano: time.Now().UnixNano()})
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.js.Publish(context.Background(), bus.Subject("t"), b); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) burst(id string, lat, lng float64, epoch, seq uint64) {
	r.t.Helper()
	b, err := proto.Marshal(&pb.Position{VehicleId: id, Lat: lat, Lng: lng, Epoch: epoch, Seq: seq, TimeUnixNano: time.Now().UnixNano()})
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.js.PublishAsync(bus.Subject("t"), b); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) flush() {
	r.t.Helper()
	select {
	case <-r.js.PublishAsyncComplete():
	case <-time.After(10 * time.Second):
		r.t.Fatalf("%d async publishes still pending", r.js.PublishAsyncPending())
	}
}

func (r *rig) settle() {
	r.t.Helper()
	jstest.Wait(r.t, "gateway to consume", func() bool {
		ch := make(chan bool, 1)
		if !r.g.do(func() { ch <- len(r.g.in) == 0 }) {
			return true
		}
		return <-ch
	})
	time.Sleep(50 * time.Millisecond)
}

func (r *rig) consistent() {
	r.t.Helper()
	errs := make(chan []string, 1)
	if !r.g.do(func() { errs <- r.g.audit() }) {
		return
	}
	for _, e := range <-errs {
		r.t.Error(e)
	}
}

func (g *Gateway) audit() []string {
	var out []string
	held := 0
	for c := range g.clients {
		held += len(c.members)
		for i, e := range c.members {
			id := e.t.id
			if e.c != c || int(e.pos) != i || g.watch[id] != e.t || int(e.slot) >= len(e.t.links) || e.t.links[e.slot] != e {
				out = append(out, fmt.Sprintf("member %s of a client is missing from watch", id))
			}
			if p, ok := g.idx.Get(id); !ok || !c.box.has(p.Lat, p.Lng) {
				out = append(out, fmt.Sprintf("member %s is outside its client's box", id))
			}
		}
		for _, cell := range c.cells {
			s := g.subs[cell]
			if s == nil {
				out = append(out, "a client's cell has no group")
				continue
			}
			if i, ok := s.at[c]; !ok || s.cs[i] != c || s.boxes[i] != c.box {
				out = append(out, "a group entry does not match its client")
			}
		}
	}
	for id, w := range g.watch {
		if len(w.links) == 0 {
			out = append(out, "empty watch set for "+id)
		}
		for _, e := range w.links {
			c := e.c
			if int(e.pos) >= len(c.members) || c.members[e.pos] != e {
				out = append(out, "watch entry without membership for "+id)
			}
			if _, ok := g.clients[c]; !ok {
				out = append(out, "watch entry for a removed client")
			}
		}
	}
	if held != g.members {
		out = append(out, fmt.Sprintf("%d members counted, clients hold %d", g.members, held))
	}
	n := 0
	for _, s := range g.subs {
		if len(s.cs) == 0 || len(s.cs) != len(s.boxes) || len(s.cs) != len(s.at) {
			out = append(out, "group slices and index disagree")
		}
		for i, c := range s.cs {
			if s.at[c] != i {
				out = append(out, "group index points to the wrong slot")
			}
		}
		n += len(s.cs)
	}
	m := 0
	for c := range g.clients {
		m += len(c.cells)
	}
	if n != m {
		out = append(out, fmt.Sprintf("groups hold %d entries, clients cover %d cells", n, m))
	}
	return out
}

func (r *rig) count(name string, labels ...string) float64 {
	fams, err := r.reg.Gather()
	if err != nil {
		r.t.Fatal(err)
	}
	var v float64
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.Metric {
			if len(labels) == 0 || (len(m.Label) > 0 && m.Label[0].GetValue() == labels[0]) {
				v += m.GetCounter().GetValue() + m.GetGauge().GetValue()
			}
		}
	}
	return v
}

func (r *rig) dump() {
	fams, err := r.reg.Gather()
	if err != nil {
		r.t.Fatal(err)
	}
	for _, f := range fams {
		for _, m := range f.Metric {
			var l []string
			for _, p := range m.Label {
				l = append(l, p.GetName()+"="+p.GetValue())
			}
			v := m.GetCounter().GetValue() + m.GetGauge().GetValue() + float64(m.GetHistogram().GetSampleCount())
			r.t.Logf("%s{%s} %v", f.GetName(), strings.Join(l, ","), v)
		}
	}
}

type veh struct {
	ID    string  `json:"id"`
	Lat   float64 `json:"lat"`
	Lng   float64 `json:"lng"`
	Epoch uint64  `json:"epoch"`
	Vseq  uint64  `json:"vseq"`
	T     int64   `json:"t"`
	Left  bool    `json:"left"`
}

type msg struct {
	V        int     `json:"v"`
	Type     string  `json:"type"`
	ID       *uint64 `json:"id"`
	Seq      uint64  `json:"seq"`
	Cells    int     `json:"cells"`
	Snapshot int     `json:"snapshot"`
	Dropped  int     `json:"dropped"`
	Code     string  `json:"code"`
	Sent     int64   `json:"sent"`
	Vehicles []veh   `json:"vehicles"`
}

type wsc struct {
	t     *testing.T
	conn  *websocket.Conn
	ch    chan msg
	done  chan error
	state map[string]veh
	box   Box
}

func dial(t *testing.T, url string, protos ...string) (*websocket.Conn, *http.Response, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: protos})
}

func connect(t *testing.T, url string) *wsc {
	t.Helper()
	conn, _, err := dial(t, url, Subprotocol, "bearer."+tok)
	if err != nil {
		t.Fatal(err)
	}
	c := &wsc{t: t, conn: conn, ch: make(chan msg, 1<<16), done: make(chan error, 1), state: map[string]veh{}}
	go c.read()
	t.Cleanup(func() { conn.CloseNow() })
	return c
}

func (c *wsc) read() {
	var last uint64
	for {
		_, b, err := c.conn.Read(context.Background())
		if err != nil {
			c.done <- err
			close(c.ch)
			return
		}
		var m msg
		if err := json.Unmarshal(b, &m); err != nil {
			c.done <- fmt.Errorf("bad server message %q: %w", b, err)
			close(c.ch)
			return
		}
		if m.V != 1 || m.Seq != last+1 {
			c.done <- fmt.Errorf("message v=%d seq=%d after seq %d", m.V, m.Seq, last)
			close(c.ch)
			return
		}
		last = m.Seq
		c.ch <- m
	}
}

func (c *wsc) send(v any) {
	c.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.conn.Write(context.Background(), websocket.MessageText, b); err != nil {
		c.t.Fatal(err)
	}
}

func (c *wsc) next(d time.Duration) (msg, bool) {
	select {
	case m, ok := <-c.ch:
		if !ok {
			return msg{}, false
		}
		c.apply(m)
		return m, true
	case <-time.After(d):
		return msg{}, false
	}
}

func (c *wsc) apply(m msg) {
	for _, v := range m.Vehicles {
		if v.Left {
			delete(c.state, v.ID)
			continue
		}
		if old, ok := c.state[v.ID]; ok && (v.Epoch < old.Epoch || (v.Epoch == old.Epoch && v.Vseq <= old.Vseq)) {
			c.t.Errorf("%s went from (%d,%d) to (%d,%d)", v.ID, old.Epoch, old.Vseq, v.Epoch, v.Vseq)
		}
		if !c.box.has(v.Lat, v.Lng) {
			c.t.Errorf("%s at %v,%v delivered outside the viewport %+v", v.ID, v.Lat, v.Lng, c.box)
		}
		c.state[v.ID] = v
	}
}

func (c *wsc) expect(typ string) msg {
	c.t.Helper()
	for {
		m, ok := c.next(5 * time.Second)
		if !ok {
			c.t.Fatalf("no %s message", typ)
		}
		if m.Type == typ {
			return m
		}
		if m.Type != "positions" {
			c.t.Fatalf("got %+v while waiting for %s", m, typ)
		}
	}
}

func (c *wsc) subscribe(id uint64, b Box) msg {
	c.t.Helper()
	c.box = b
	c.send(map[string]any{"v": 1, "type": "subscribe", "id": id, "viewport": b})
	m := c.expect("subscribed")
	if m.ID == nil || *m.ID != id {
		c.t.Fatalf("subscribed reply %+v for request %d", m, id)
	}
	return m
}

func (c *wsc) drain(d time.Duration) []msg {
	var out []msg
	for {
		m, ok := c.next(d)
		if !ok {
			return out
		}
		out = append(out, m)
	}
}

func (c *wsc) ids() []string {
	var out []string
	for id := range c.state {
		out = append(out, id)
	}
	return sorted(out)
}

func sorted(s []string) []string {
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if s[j] < s[i] {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s
}

func eq(a, b []string) bool { return strings.Join(a, ",") == strings.Join(b, ",") }

func TestAuth(t *testing.T) {
	r := start(t, testConfig())
	for _, protos := range [][]string{nil, {Subprotocol}, {Subprotocol, "bearer.wrong-token-xxxxxxx"}, {Subprotocol, "bearer." + tok + "x"}} {
		_, res, err := dial(t, r.url, protos...)
		if err == nil || res == nil || res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("protocols %v: err %v, response %v", protos, err, res)
		}
	}
	conn, _, err := dial(t, r.url, "bearer."+tok)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = conn.Read(context.Background())
	if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Fatalf("without %s: %v", Subprotocol, err)
	}
	c := connect(t, r.url)
	if c.conn.Subprotocol() != Subprotocol {
		t.Fatalf("negotiated %q", c.conn.Subprotocol())
	}
	c.send(map[string]any{"v": 1, "type": "ping", "id": 9})
	if m := c.expect("pong"); *m.ID != 9 {
		t.Fatalf("pong %+v", m)
	}
	if got := r.count("geofleet_ws_connections_refused_total", "auth"); got != 4 {
		t.Fatalf("auth refusals %v", got)
	}
}

func TestLimits(t *testing.T) {
	cfg := testConfig()
	cfg.MaxConns = 3
	cfg.MaxPerUser = 2
	cfg.Tokens["fedcba9876543210"] = "other"
	r := start(t, cfg)
	connect(t, r.url)
	connect(t, r.url)
	if _, res, err := dial(t, r.url, Subprotocol, "bearer."+tok); err == nil || res.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("third connection of one user: %v %v", err, res)
	}
	conn, _, err := dial(t, r.url, Subprotocol, "bearer.fedcba9876543210")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, res, err := dial(t, r.url, Subprotocol, "bearer.fedcba9876543210"); err == nil || res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("fourth connection: %v %v", err, res)
	}
}

func TestFiltering(t *testing.T) {
	r := start(t, testConfig())
	a, b, c := connect(t, r.url), connect(t, r.url), connect(t, r.url)
	a.subscribe(1, boxA)
	b.subscribe(1, boxB)
	c.subscribe(1, boxC)
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.pub("inB", 41.055, 29.055, 1, 1)
	r.pub("edgeA", boxA.North, boxA.East, 1, 1)
	r.pub("nearA", 41.0101, 29.005, 1, 1)
	r.pub("between", 41.03, 29.03, 1, 1)
	r.pub("far", 40.5, 28.5, 1, 1)
	r.settle()
	a.drain(200 * time.Millisecond)
	b.drain(200 * time.Millisecond)
	c.drain(200 * time.Millisecond)
	if got := a.ids(); !eq(got, []string{"edgeA", "inA"}) {
		t.Fatalf("A got %v", got)
	}
	if got := b.ids(); !eq(got, []string{"inB"}) {
		t.Fatalf("B got %v", got)
	}
	if got := c.ids(); !eq(got, []string{"between", "edgeA", "inA", "inB", "nearA"}) {
		t.Fatalf("C got %v", got)
	}
	r.consistent()
}

func TestLeftAndReturn(t *testing.T) {
	r := start(t, testConfig())
	a := connect(t, r.url)
	a.subscribe(1, boxA)
	r.pub("v", 41.009, 29.005, 1, 1)
	r.settle()
	a.drain(100 * time.Millisecond)
	if !eq(a.ids(), []string{"v"}) {
		t.Fatalf("state %v", a.ids())
	}
	r.pub("v", 41.0105, 29.005, 1, 2)
	r.settle()
	var lefts int
	for _, m := range a.drain(200 * time.Millisecond) {
		for _, v := range m.Vehicles {
			if v.Left {
				lefts++
			}
		}
	}
	if lefts != 1 || len(a.ids()) != 0 {
		t.Fatalf("%d left events, state %v", lefts, a.ids())
	}
	r.pub("v", 41.0106, 29.005, 1, 3)
	r.pub("v", 41.011, 29.005, 1, 4)
	r.settle()
	if ms := a.drain(200 * time.Millisecond); len(ms) != 0 {
		t.Fatalf("messages after the vehicle left: %+v", ms)
	}
	r.pub("v", 41.005, 29.005, 1, 5)
	r.settle()
	a.drain(200 * time.Millisecond)
	if s, ok := a.state["v"]; !ok || s.Vseq != 5 {
		t.Fatalf("after coming back: %+v", a.state)
	}
	r.consistent()
}

func TestViewportChange(t *testing.T) {
	r := start(t, testConfig())
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.pub("inB", 41.055, 29.055, 1, 1)
	r.pub("inB2", 41.056, 29.056, 1, 1)
	r.settle()
	a := connect(t, r.url)
	if m := a.subscribe(1, boxA); m.Snapshot != 1 || m.Cells == 0 {
		t.Fatalf("first subscribe %+v", m)
	}
	a.drain(200 * time.Millisecond)
	if !eq(a.ids(), []string{"inA"}) {
		t.Fatalf("after first snapshot %v", a.ids())
	}
	m := a.subscribe(2, boxB)
	if m.Snapshot != 2 {
		t.Fatalf("second subscribe %+v", m)
	}
	a.drain(200 * time.Millisecond)
	if !eq(a.ids(), []string{"inB", "inB2"}) {
		t.Fatalf("after moving the viewport %v", a.ids())
	}
	r.pub("inA", 41.006, 29.006, 1, 2)
	r.pub("inB", 41.057, 29.057, 1, 2)
	r.settle()
	a.drain(200 * time.Millisecond)
	if a.state["inB"].Vseq != 2 || len(a.ids()) != 2 {
		t.Fatalf("updates after the move: %v", a.state)
	}
	if m := a.subscribe(3, boxC); m.Snapshot != 1 {
		t.Fatalf("widening to C queued %d, want only inA", m.Snapshot)
	}
	a.drain(200 * time.Millisecond)
	if !eq(a.ids(), []string{"inA", "inB", "inB2"}) {
		t.Fatalf("after widening %v", a.ids())
	}
	r.consistent()
	ch := make(chan int, 1)
	r.g.do(func() { ch <- len(r.g.subs) })
	if got := <-ch; got != len(mustCover(t, boxC)) {
		t.Fatalf("%d subscribed cells, want the %d of C only", got, len(mustCover(t, boxC)))
	}
}

func mustCover(t *testing.T, b Box) []any {
	cells, err := cover(b, 7, 2000)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]any, len(cells))
	for i := range cells {
		out[i] = cells[i]
	}
	return out
}

func TestInvalidRequests(t *testing.T) {
	cfg := testConfig()
	cfg.MaxCells = 50
	r := start(t, cfg)
	a := connect(t, r.url)
	a.subscribe(1, boxA)
	cases := []struct {
		body any
		code string
	}{
		{map[string]any{"v": 1, "type": "subscribe", "id": 2, "viewport": Box{South: 41.1, West: 29, North: 41, East: 29.1}}, "invalid_viewport"},
		{map[string]any{"v": 1, "type": "subscribe", "id": 3, "viewport": Box{South: 41, West: 179, North: 41.1, East: -179}}, "invalid_viewport"},
		{map[string]any{"v": 1, "type": "subscribe", "id": 4, "viewport": Box{South: 95, West: 29, North: 96, East: 29.1}}, "invalid_viewport"},
		{map[string]any{"v": 1, "type": "subscribe", "id": 5, "viewport": Box{South: 40, West: 28, North: 42, East: 30}}, "viewport_too_large"},
		{map[string]any{"v": 1, "type": "subscribe", "id": 6}, "bad_message"},
		{map[string]any{"v": 2, "type": "subscribe", "id": 7}, "unsupported_version"},
		{map[string]any{"v": 1, "type": "teleport", "id": 8}, "bad_message"},
		{map[string]any{"v": 1, "id": 9}, "bad_message"},
		{"not an object", "bad_message"},
	}
	for _, c := range cases {
		a.send(c.body)
		m := a.expect("error")
		if m.Code != c.code {
			t.Fatalf("%v: code %q, want %q", c.body, m.Code, c.code)
		}
	}
	for _, raw := range []string{`{"v":1,"type":`, `{"v":1,"type":"subscribe","viewport":{"south":"x"}}`} {
		if err := a.conn.Write(context.Background(), websocket.MessageText, []byte(raw)); err != nil {
			t.Fatal(err)
		}
		if m := a.expect("error"); m.Code != "bad_message" {
			t.Fatalf("%s: %+v", raw, m)
		}
	}
	if err := a.conn.Write(context.Background(), websocket.MessageBinary, []byte(`{"v":1,"type":"ping"}`)); err != nil {
		t.Fatal(err)
	}
	if m := a.expect("error"); m.Code != "bad_message" {
		t.Fatalf("binary: %+v", m)
	}
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.settle()
	a.drain(200 * time.Millisecond)
	if !eq(a.ids(), []string{"inA"}) {
		t.Fatalf("the first subscription did not survive the bad requests: %v", a.ids())
	}

	big := connect(t, r.url)
	if err := big.conn.Write(context.Background(), websocket.MessageText, []byte(`{"v":1,"type":"ping","pad":"`+strings.Repeat("x", readLimit)+`"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-big.done:
		if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
			t.Fatalf("oversized message: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("oversized message did not close the connection")
	}
}

func TestDuplicateAndStale(t *testing.T) {
	r := start(t, testConfig())
	a := connect(t, r.url)
	a.subscribe(1, boxA)
	r.pub("v", 41.005, 29.005, 1, 2)
	r.settle()
	r.pub("v", 41.006, 29.006, 1, 1)
	r.pub("v", 41.007, 29.007, 1, 2)
	r.pub("v", 41.008, 29.008, 0, 9)
	r.pub("", 41.008, 29.008, 1, 9)
	r.settle()
	var got []veh
	for _, m := range a.drain(200 * time.Millisecond) {
		got = append(got, m.Vehicles...)
	}
	if len(got) != 1 || got[0].Vseq != 2 || got[0].Lat != 41.005 {
		t.Fatalf("delivered %+v", got)
	}
	if s := r.count("geofleet_ws_positions_total", "stale"); s != 2 {
		t.Fatalf("stale %v", s)
	}
	if s := r.count("geofleet_ws_positions_total", "invalid"); s != 2 {
		t.Fatalf("invalid %v", s)
	}
}

func TestSlowClient(t *testing.T) {
	cfg := testConfig()
	cfg.Queue = 64
	cfg.Stall = 300 * time.Millisecond
	cfg.WriteTimeout = 300 * time.Millisecond
	r := start(t, cfg)
	healthy := connect(t, r.url)
	healthy.subscribe(1, boxC)

	conn, _, err := dial(t, r.url, Subprotocol, "bearer."+tok)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	b, _ := json.Marshal(map[string]any{"v": 1, "type": "subscribe", "id": 1, "viewport": boxC})
	if err := conn.Write(context.Background(), websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}

	const vehicles = 2000
	pad := strings.Repeat("p", 100)
	at := func(v int) (float64, float64) { return 41.0 + float64(v%80)*0.0008, 29.0 + float64(v/80)*0.0008 }
	stop := make(chan struct{})
	var dw sync.WaitGroup
	dw.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				healthy.next(10 * time.Millisecond)
			}
		}
	})
	var rounds uint64
	deadline := time.Now().Add(90 * time.Second)
	for r.count("geofleet_ws_slow_clients_disconnected_total") == 0 {
		if time.Now().After(deadline) {
			r.dump()
			t.Fatalf("slow client still connected after %d rounds of %d positions", rounds, vehicles)
		}
		rounds++
		for v := range vehicles {
			lat, lng := at(v)
			r.burst(fmt.Sprintf("%s-%04d", pad, v), lat, lng, 1, rounds)
		}
		r.flush()
	}
	close(stop)
	dw.Wait()
	t.Logf("slow client disconnected after %d rounds of %d positions", rounds, vehicles)
	r.settle()
	healthy.drain(300 * time.Millisecond)

	for v := range vehicles {
		lat, lng := at(v)
		r.pub(fmt.Sprintf("%s-%04d", pad, v), lat, lng, 1, rounds+1)
		if v%32 == 31 {
			r.settle()
			healthy.drain(5 * time.Millisecond)
		}
	}
	r.settle()
	healthy.drain(300 * time.Millisecond)
	if got := len(healthy.state); got != vehicles {
		t.Fatalf("healthy client shows %d vehicles, want %d", got, vehicles)
	}
	for id, v := range healthy.state {
		if v.Vseq != rounds+1 {
			t.Fatalf("healthy client has %s at seq %d, want %d", id, v.Vseq, rounds+1)
		}
	}
	select {
	case err := <-healthy.done:
		t.Fatalf("healthy client was disconnected: %v", err)
	default:
	}
	dropped, coalesced := r.count("geofleet_ws_messages_dropped_total"), r.count("geofleet_ws_messages_coalesced_total")
	t.Logf("dropped %v coalesced %v", dropped, coalesced)
	if dropped == 0 {
		t.Fatal("a full queue dropped nothing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		if _, _, err := conn.Read(ctx); err != nil {
			if s := websocket.CloseStatus(err); s != websocket.StatusPolicyViolation && !errors.Is(err, io.EOF) && s != -1 {
				t.Fatalf("slow client closed with %v", err)
			}
			break
		}
	}
	jstest.Wait(t, "active connections", func() bool { return r.count("geofleet_ws_connections_active") == 1 })
	r.consistent()
}

func TestFlushInterval(t *testing.T) {
	cfg := testConfig()
	cfg.Flush = 200 * time.Millisecond
	r := start(t, cfg)
	a := connect(t, r.url)
	a.subscribe(1, boxC)
	a.drain(300 * time.Millisecond)
	for k := range 40 {
		r.pub(fmt.Sprintf("v%02d", k), 41.0+float64(k)*0.001, 29.0, 1, 1)
		time.Sleep(25 * time.Millisecond)
	}
	r.settle()
	var sent []int64
	for _, m := range a.drain(500 * time.Millisecond) {
		if m.Type == "positions" {
			sent = append(sent, m.Sent)
		}
	}
	if len(a.state) != 40 {
		t.Fatalf("%d vehicles delivered, want 40", len(a.state))
	}
	if len(sent) < 3 || len(sent) > 8 {
		t.Fatalf("%d frames for 40 positions over 1 s with a 200 ms flush interval", len(sent))
	}
	for i := 1; i < len(sent); i++ {
		if gap := time.Duration(sent[i] - sent[i-1]); gap < cfg.Flush-10*time.Millisecond {
			t.Fatalf("frames %d and %d were written %v apart", i-1, i, gap)
		}
	}
}

func TestReconnectClient(t *testing.T) {
	r := start(t, testConfig())
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.settle()
	a := connect(t, r.url)
	a.subscribe(1, boxA)
	a.drain(100 * time.Millisecond)
	a.conn.Close(websocket.StatusNormalClosure, "")
	r.pub("inA", 41.006, 29.006, 1, 2)
	r.settle()

	b := connect(t, r.url)
	m := b.subscribe(1, boxA)
	if m.Snapshot != 1 {
		t.Fatalf("new connection: %+v", m)
	}
	b.drain(200 * time.Millisecond)
	if b.state["inA"].Vseq != 2 {
		t.Fatalf("snapshot after reconnect: %+v", b.state)
	}
	jstest.Wait(t, "first connection to be removed", func() bool { return r.count("geofleet_ws_connections_active") == 1 })
}

func TestShutdownAndRestart(t *testing.T) {
	s, js := setup(t)
	r := launch(t, s, js, s.URL(), testConfig())
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.settle()
	var cs []*wsc
	for range 20 {
		c := connect(t, r.url)
		c.subscribe(1, boxA)
		cs = append(cs, c)
	}
	if r.g.Closing() {
		t.Fatal("running gateway reports that it is closing")
	}
	r.end()
	if !r.g.Closing() {
		t.Fatal("stopped gateway does not report that it is closing")
	}
	for _, c := range cs {
		select {
		case err := <-c.done:
			if websocket.CloseStatus(err) != websocket.StatusGoingAway {
				t.Fatalf("closed with %v, want going away", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("client not closed at shutdown")
		}
	}

	r2 := launch(t, s, js, s.URL(), testConfig())
	c := connect(t, r2.url)
	if m := c.subscribe(1, boxA); m.Snapshot != 0 {
		t.Fatalf("restarted gateway had %d vehicles before any new position", m.Snapshot)
	}
	r2.pub("inA", 41.006, 29.006, 1, 2)
	r2.settle()
	c.drain(200 * time.Millisecond)
	if c.state["inA"].Vseq != 2 {
		t.Fatalf("after restart: %+v", c.state)
	}
}

func TestConcurrentClients(t *testing.T) {
	r := start(t, testConfig())
	stop := make(chan struct{})
	var pubs sync.WaitGroup
	pubs.Go(func() {
		for seq := uint64(1); ; seq++ {
			select {
			case <-stop:
				return
			default:
			}
			for v := range 50 {
				r.pub(fmt.Sprintf("v%d", v), 41.0+float64(v)*0.0012, 29.0+float64(v)*0.0012, 1, seq)
			}
		}
	})
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			for k := range 5 {
				conn, _, err := dial(t, r.url, Subprotocol, "bearer."+tok)
				if err != nil {
					t.Error(err)
					return
				}
				box := []Box{boxA, boxB, boxC}[(i+k)%3]
				b, _ := json.Marshal(map[string]any{"v": 1, "type": "subscribe", "id": k, "viewport": box})
				conn.Write(context.Background(), websocket.MessageText, b)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(5+i%20)*time.Millisecond)
				for {
					if _, _, err := conn.Read(ctx); err != nil {
						break
					}
				}
				cancel()
				if k%2 == 0 {
					conn.Close(websocket.StatusNormalClosure, "")
				} else {
					conn.CloseNow()
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	pubs.Wait()
	jstest.Wait(t, "all connections to be removed", func() bool {
		ch := make(chan [2]int, 1)
		r.g.do(func() { ch <- [2]int{len(r.g.clients), len(r.g.subs) + len(r.g.watch)} })
		got := <-ch
		return got == [2]int{0, 0} && r.count("geofleet_ws_connections_active") == 0
	})
	r.consistent()
	if got := r.count("geofleet_ws_connections_total"); got != 500 {
		t.Fatalf("%v connections accepted, want 500", got)
	}
}

type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	open   bool
	conns  []net.Conn
}

func newProxy(t *testing.T, target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, target: target, open: true}
	go p.serve()
	t.Cleanup(func() { ln.Close(); p.cut() })
	return p
}

func (p *proxy) url() string { return "nats://" + p.ln.Addr().String() }

func (p *proxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if !p.open {
			p.mu.Unlock()
			c.Close()
			continue
		}
		u, err := net.Dial("tcp", p.target)
		if err != nil {
			p.mu.Unlock()
			c.Close()
			continue
		}
		p.conns = append(p.conns, c, u)
		p.mu.Unlock()
		go func() { io.Copy(u, c); u.Close() }()
		go func() { io.Copy(c, u); c.Close() }()
	}
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.open = false
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *proxy) restore() {
	p.mu.Lock()
	p.open = true
	p.mu.Unlock()
}

func startIngest(t *testing.T, js jetstream.JetStream) {
	before := consumers(t, js)
	idx, err := geo.New(9)
	if err != nil {
		t.Fatal(err)
	}
	ing, err := ingest.New(context.Background(), js, idx, ingest.Defaults("ingest"), prometheus.NewRegistry(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { ing.Run(ctx) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	jstest.Wait(t, "ingest consumer", func() bool { return consumers(t, js) > before })
}

func outage(t *testing.T, ingest bool, down, idle time.Duration) int {
	s, js := setup(t)
	if ingest {
		startIngest(t, js)
	}
	p := newProxy(t, strings.TrimPrefix(s.URL(), "nats://"))
	cfg := testConfig()
	cfg.ConsumerIdle = idle
	r := launch(t, s, js, p.url(), cfg)
	a := connect(t, r.url)
	a.subscribe(1, boxC)

	r.pub("before", 41.005, 29.005, 1, 1)
	r.settle()
	a.drain(200 * time.Millisecond)

	p.cut()
	const n = 50
	for v := range n {
		r.pub(fmt.Sprintf("during%02d", v), 41.0+float64(v)*0.001, 29.02, 1, 1)
	}
	time.Sleep(down)
	p.restore()
	jstest.Wait(t, "gateway to reconnect", func() bool { return r.count("geofleet_ws_nats_reconnects_total") >= 1 })

	time.Sleep(2 * time.Second)
	r.pub("after", 41.006, 29.006, 1, 1)
	jstest.Wait(t, "a position published after the outage", func() bool {
		a.drain(50 * time.Millisecond)
		_, ok := a.state["after"]
		return ok
	})
	got := 0
	for v := range n {
		if _, ok := a.state[fmt.Sprintf("during%02d", v)]; ok {
			got++
		}
	}
	t.Logf("ingest consumer %v, outage %v, consumer idle %v: %d of %d positions published during the outage delivered", ingest, down, idle, got, n)
	return got
}

func TestNATSOutageShort(t *testing.T) {
	for _, ingest := range []bool{false, true} {
		outage(t, ingest, 500*time.Millisecond, 10*time.Second)
	}
}

func TestNATSOutageExpired(t *testing.T) {
	for _, ingest := range []bool{false, true} {
		if got := outage(t, ingest, 4*time.Second, time.Second); got != 0 {
			t.Fatalf("ingest %v: %d positions survived the expired consumer", ingest, got)
		}
	}
}

func TestNATSServerRestart(t *testing.T) {
	s, js := setup(t)
	r := launch(t, s, js, s.URL(), testConfig())
	a := connect(t, r.url)
	a.subscribe(1, boxA)
	r.pub("inA", 41.005, 29.005, 1, 1)
	r.settle()
	a.drain(100 * time.Millisecond)

	s.Down()
	s.Up()
	_, js2 := s.Connect()
	r.js = js2
	jstest.Wait(t, "gateway to reconnect", func() bool { return r.count("geofleet_ws_nats_reconnects_total") >= 1 })
	jstest.Wait(t, "a position after the restart", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		b, _ := proto.Marshal(&pb.Position{VehicleId: "inA", Lat: 41.006, Lng: 29.006, Epoch: 1, Seq: 2, TimeUnixNano: time.Now().UnixNano()})
		if _, err := js2.Publish(ctx, bus.Subject("t"), b); err != nil {
			return false
		}
		a.drain(300 * time.Millisecond)
		return a.state["inA"].Vseq == 2
	})
}
