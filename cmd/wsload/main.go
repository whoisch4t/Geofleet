package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coder/websocket"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type box struct {
	South float64 `json:"south"`
	West  float64 `json:"west"`
	North float64 `json:"north"`
	East  float64 `json:"east"`
}

func (b box) has(lat, lng float64) bool {
	return lat >= b.South && lat <= b.North && lng >= b.West && lng <= b.East
}

var region = box{South: 40.97, West: 28.90, North: 41.10, East: 29.10}

var sizes = map[string][2]float64{
	"street":   {0.004, 0.005},
	"district": {0.03, 0.04},
	"city":     {region.North - region.South, region.East - region.West},
}

const step = 10 * time.Microsecond

type hist struct{ b []atomic.Int64 }

func newHist(max time.Duration) *hist { return &hist{b: make([]atomic.Int64, max/step+1)} }

func (h *hist) add(d time.Duration) {
	i := int(max(d, 0) / step)
	if i >= len(h.b) {
		i = len(h.b) - 1
	}
	h.b[i].Add(1)
}

func (h *hist) count() int64 {
	var n int64
	for i := range h.b {
		n += h.b[i].Load()
	}
	return n
}

func (h *hist) q(p float64) string {
	n := h.count()
	if n == 0 {
		return "-"
	}
	rank := int64(math.Ceil(p * float64(n)))
	var c int64
	for i := range h.b {
		c += h.b[i].Load()
		if c >= rank {
			if i == len(h.b)-1 {
				return ">" + (time.Duration(i) * step).String()
			}
			return fmt.Sprintf("%.2f", float64(time.Duration(i+1)*step)/1e6)
		}
	}
	return "-"
}

type counters struct {
	dials, dialFails, subscribed, disconnects, frames, events, lefts, dropped, errors atomic.Int64
	seqGaps, outside, order, badJSON, unexpected                                      atomic.Int64
}

type load struct {
	url      string
	token    string
	slowFrac float64
	slowWait time.Duration
	checkN   int
	mix      []string
	seed     uint64
	measure  atomic.Bool
	c        counters
	e2e, ws  *hist
	connect  *hist
	reconn   *hist
	mu       sync.Mutex
	closes   map[string]int
	kinds    map[string]int
}

type entry struct {
	ID    string  `json:"id"`
	Lat   float64 `json:"lat"`
	Lng   float64 `json:"lng"`
	Epoch uint64  `json:"epoch"`
	Vseq  uint64  `json:"vseq"`
	T     int64   `json:"t"`
	Left  bool    `json:"left"`
}

type frame struct {
	V        int     `json:"v"`
	Type     string  `json:"type"`
	Seq      uint64  `json:"seq"`
	Sent     int64   `json:"sent"`
	Dropped  int     `json:"dropped"`
	Code     string  `json:"code"`
	Vehicles []entry `json:"vehicles"`
}

func main() {
	l := &load{closes: map[string]int{}, kinds: map[string]int{}}
	flag.StringVar(&l.url, "url", "ws://localhost:8080/ws", "gateway WebSocket URL")
	metricsURL := flag.String("metrics", "http://localhost:9103", "gateway metrics base URL, empty to skip")
	clients := flag.Int("clients", 1000, "concurrent clients")
	rate := flag.Int("rate", 500, "new connections per second during ramp up")
	mix := flag.String("mix", "street:0.8,district:0.19,city:0.01", "viewport kinds and their shares")
	overlap := flag.Bool("overlap", false, "centre every viewport on the point given by -centre")
	centreFlag := flag.String("centre", "41.0082,28.9784", "lat,lng of the shared centre for -overlap")
	flag.Float64Var(&l.slowFrac, "slow", 0, "fraction of clients that read slowly")
	flag.DurationVar(&l.slowWait, "slow-wait", 100*time.Millisecond, "pause of a slow client after every frame")
	flag.IntVar(&l.checkN, "check-every", 20, "check per-vehicle order on one client in this many")
	warmup := flag.Duration("warmup", 20*time.Second, "time after ramp up before measuring")
	window := flag.Duration("window", 60*time.Second, "measurement window")
	seed := flag.Uint64("seed", 1, "random seed")
	flag.Parse()
	l.token = os.Getenv("GEOFLEET_WS_TOKEN")
	l.seed = *seed
	if l.token == "" {
		fmt.Fprintln(os.Stderr, "set GEOFLEET_WS_TOKEN")
		os.Exit(2)
	}
	var err error
	if l.mix, err = parseMix(*mix); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	l.e2e, l.ws = newHist(10*time.Second), newHist(10*time.Second)
	l.connect, l.reconn = newHist(30*time.Second), newHist(60*time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var clat, clng float64
	if _, err := fmt.Sscanf(*centreFlag, "%f,%f", &clat, &clng); err != nil || !region.has(clat, clng) {
		fmt.Fprintln(os.Stderr, "-centre must be lat,lng inside the region")
		os.Exit(2)
	}

	var wg sync.WaitGroup
	ramp := time.Now()
	tick := time.NewTicker(time.Second / time.Duration(max(*rate, 1)))
	for i := range *clients {
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
		if ctx.Err() != nil {
			break
		}
		kind := l.mix[i%len(l.mix)]
		rnd := rand.New(rand.NewPCG(l.seed, uint64(i)+1))
		b := place(kind, rnd.Float64(), rnd.Float64())
		if *overlap {
			b = around(kind, clat, clng)
		}
		l.mu.Lock()
		l.kinds[kind]++
		l.mu.Unlock()
		wg.Go(func() { l.client(ctx, i, b, rnd) })
	}
	tick.Stop()
	fmt.Fprintf(os.Stderr, "ramp of %d clients took %v\n", *clients, time.Since(ramp).Round(time.Millisecond))

	go progress(ctx, l)
	sleep(ctx, *warmup)
	g0 := scrape(*metricsURL)
	c0 := l.snapshot()
	l.measure.Store(true)
	start := time.Now()
	var rss, queued []float64
	for time.Since(start) < *window && ctx.Err() == nil {
		sleep(ctx, time.Second)
		s := scrape(*metricsURL)
		rss = append(rss, sum(s, "process_resident_memory_bytes"))
		queued = append(queued, sum(s, "geofleet_ws_outbound_queued"))
	}
	l.measure.Store(false)
	secs := time.Since(start).Seconds()
	c1 := l.snapshot()
	g1 := scrape(*metricsURL)
	stop()
	wg.Wait()

	report(l, *clients, *mix, *overlap, secs, c0, c1, g0, g1, rss, queued)
}

func parseMix(s string) ([]string, error) {
	var out []string
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(part, ":")
		f, err := strconv.ParseFloat(v, 64)
		if _, known := sizes[k]; !ok || err != nil || !known || f < 0 {
			return nil, fmt.Errorf("mix entry %q: want kind:share with kind street, district or city", part)
		}
		for range int(math.Round(f * 100)) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty mix")
	}
	rand.New(rand.NewPCG(7, 7)).Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out, nil
}

func place(kind string, u, v float64) box {
	sz := sizes[kind]
	s := region.South + u*(region.North-region.South-sz[0])
	w := region.West + v*(region.East-region.West-sz[1])
	return box{South: s, West: w, North: s + sz[0], East: w + sz[1]}
}

func around(kind string, lat, lng float64) box {
	sz := sizes[kind]
	s := min(max(lat-sz[0]/2, region.South), region.North-sz[0])
	w := min(max(lng-sz[1]/2, region.West), region.East-sz[1])
	return box{South: s, West: w, North: s + sz[0], East: w + sz[1]}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (l *load) client(ctx context.Context, id int, b box, rnd *rand.Rand) {
	slow := rnd.Float64() < l.slowFrac
	check := l.checkN > 0 && id%l.checkN == 0
	var down time.Time
	attempt := 0
	for ctx.Err() == nil {
		t0 := time.Now()
		dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		conn, _, err := websocket.Dial(dctx, l.url, &websocket.DialOptions{Subprotocols: []string{"geofleet.v1", "bearer." + l.token}})
		cancel()
		l.c.dials.Add(1)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			l.c.dialFails.Add(1)
			d := min(100*time.Millisecond<<min(attempt, 6), 5*time.Second)
			sleep(ctx, time.Duration(rnd.Int64N(int64(d)))+d/2)
			attempt++
			continue
		}
		attempt = 0
		conn.SetReadLimit(1 << 20)
		why := l.session(ctx, conn, b, slow, check, t0, down)
		if ctx.Err() != nil {
			conn.Close(websocket.StatusNormalClosure, "")
			return
		}
		conn.CloseNow()
		l.c.disconnects.Add(1)
		l.mu.Lock()
		l.closes[why]++
		l.mu.Unlock()
		down = time.Now()
		sleep(ctx, time.Duration(rnd.Int64N(int64(250*time.Millisecond))))
	}
}

func (l *load) session(ctx context.Context, conn *websocket.Conn, b box, slow, check bool, t0, down time.Time) string {
	sub, _ := json.Marshal(map[string]any{"v": 1, "type": "subscribe", "id": 1, "viewport": b})
	if err := conn.Write(ctx, websocket.MessageText, sub); err != nil {
		return "write_error"
	}
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		ping := []byte(`{"v":1,"type":"ping"}`)
		for {
			sleep(pctx, 20*time.Second)
			if pctx.Err() != nil || conn.Write(pctx, websocket.MessageText, ping) != nil {
				return
			}
		}
	}()

	var f frame
	var seq uint64
	var grace time.Time
	last := map[string][2]uint64{}
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			if s := websocket.CloseStatus(err); s != -1 {
				return "close_" + strconv.Itoa(int(s))
			}
			return "read_error"
		}
		now := time.Now()
		clear(f.Vehicles[:cap(f.Vehicles)])
		f = frame{Vehicles: f.Vehicles[:0]}
		if err := json.Unmarshal(data, &f); err != nil || f.V != 1 {
			l.c.badJSON.Add(1)
			continue
		}
		if f.Seq != seq+1 {
			l.c.seqGaps.Add(1)
		}
		seq = f.Seq
		l.c.frames.Add(1)
		switch f.Type {
		case "subscribed":
			l.c.subscribed.Add(1)
			l.connect.add(now.Sub(t0))
			if !down.IsZero() {
				l.reconn.add(now.Sub(down))
			}
			grace = now.Add(3 * time.Second)
		case "positions":
			l.c.dropped.Add(int64(f.Dropped))
			measure := l.measure.Load() && now.After(grace)
			for _, e := range f.Vehicles {
				if e.Left {
					l.c.lefts.Add(1)
					continue
				}
				l.c.events.Add(1)
				if !b.has(e.Lat, e.Lng) {
					l.c.outside.Add(1)
				}
				if check {
					if p, ok := last[e.ID]; ok && (e.Epoch < p[0] || (e.Epoch == p[0] && e.Vseq <= p[1])) {
						l.c.order.Add(1)
					}
					last[e.ID] = [2]uint64{e.Epoch, e.Vseq}
				}
				if measure {
					l.e2e.add(now.Sub(time.Unix(0, e.T)))
					l.ws.add(now.Sub(time.Unix(0, f.Sent)))
				}
			}
		case "pong":
		case "error":
			l.c.errors.Add(1)
		default:
			l.c.unexpected.Add(1)
		}
		if slow {
			sleep(ctx, l.slowWait)
		}
	}
}

type snapshot map[string]int64

func (l *load) snapshot() snapshot {
	c := &l.c
	return snapshot{
		"dials": c.dials.Load(), "dial_failures": c.dialFails.Load(), "subscribed": c.subscribed.Load(),
		"disconnects": c.disconnects.Load(), "frames": c.frames.Load(), "vehicle_events": c.events.Load(),
		"left_events": c.lefts.Load(), "dropped_reported": c.dropped.Load(), "error_replies": c.errors.Load(),
		"seq_gaps": c.seqGaps.Load(), "outside_viewport": c.outside.Load(), "order_violations": c.order.Load(),
		"bad_json": c.badJSON.Load(), "unexpected_type": c.unexpected.Load(),
	}
}

func progress(ctx context.Context, l *load) {
	prev := l.snapshot()
	for ctx.Err() == nil {
		sleep(ctx, 10*time.Second)
		s := l.snapshot()
		fmt.Fprintf(os.Stderr, "subscribed=%d disconnects=%d events/s=%d frames/s=%d gaps=%d outside=%d\n",
			s["subscribed"], s["disconnects"], (s["vehicle_events"]-prev["vehicle_events"])/10, (s["frames"]-prev["frames"])/10, s["seq_gaps"], s["outside_viewport"])
		prev = s
	}
}

func report(l *load, clients int, mix string, overlap bool, secs float64, c0, c1 snapshot, g0, g1 metricsSnap, rss, queued []float64) {
	fmt.Printf("clients %d mix %s overlap %v slow %.2f slow_wait %v check_every %d\n", clients, mix, overlap, l.slowFrac, l.slowWait, l.checkN)
	l.mu.Lock()
	fmt.Printf("viewports %s\n", sorted(l.kinds))
	fmt.Printf("client_disconnect_causes %s\n", sorted(l.closes))
	l.mu.Unlock()
	fmt.Printf("window_s %.1f\n", secs)
	keys := make([]string, 0, len(c1))
	for k := range c1 {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("client_%s total=%d window=%d\n", k, c1[k], c1[k]-c0[k])
	}
	fmt.Printf("client_vehicle_events_per_s %.0f\nclient_frames_per_s %.0f\n", float64(c1["vehicle_events"]-c0["vehicle_events"])/secs, float64(c1["frames"]-c0["frames"])/secs)
	for _, h := range []struct {
		name string
		h    *hist
	}{{"e2e_producer_to_client", l.e2e}, {"gateway_write_to_client", l.ws}, {"connect_to_subscribed", l.connect}, {"reconnect_to_subscribed", l.reconn}} {
		fmt.Printf("%s_ms n=%d p50=%s p95=%s p99=%s p99.9=%s max=%s\n", h.name, h.h.count(), h.h.q(0.5), h.h.q(0.95), h.h.q(0.99), h.h.q(0.999), h.h.q(1))
	}
	if g1 == nil {
		return
	}
	d := func(n string) float64 { return sum(g1, n) - sum(g0, n) }
	fmt.Printf("gateway_cpu_cores %.2f\n", d("process_cpu_seconds_total")/secs)
	fmt.Printf("gateway_rss_mb_max %.0f\n", peak(rss)/1e6)
	fmt.Printf("gateway_goroutines %.0f\n", sum(g1, "go_goroutines"))
	fmt.Printf("gateway_connections_active %.0f\n", sum(g1, "geofleet_ws_connections_active"))
	fmt.Printf("gateway_subscription_cells %.0f\n", sum(g1, "geofleet_ws_subscription_cells"))
	fmt.Printf("gateway_positions_per_s %s\n", perLabel(g0, g1, "geofleet_ws_positions_total", secs))
	fmt.Printf("gateway_messages_sent_per_s %.0f\n", d("geofleet_ws_messages_sent_total")/secs)
	fmt.Printf("gateway_vehicle_events_sent_per_s %.0f\n", d("geofleet_ws_vehicle_events_sent_total")/secs)
	fmt.Printf("gateway_messages_received_per_s %.1f\n", d("geofleet_ws_messages_received_total")/secs)
	fmt.Printf("gateway_dropped %.0f\ngateway_coalesced %.0f\ngateway_slow_disconnected %.0f\n",
		d("geofleet_ws_messages_dropped_total"), d("geofleet_ws_messages_coalesced_total"), d("geofleet_ws_slow_clients_disconnected_total"))
	fmt.Printf("gateway_closed %s\n", perLabel(g0, g1, "geofleet_ws_connections_closed_total", 0))
	fmt.Printf("gateway_refused %s\n", perLabel(g0, g1, "geofleet_ws_connections_refused_total", 0))
	fmt.Printf("gateway_nats_reconnects %.0f\n", d("geofleet_ws_nats_reconnects_total"))
	fmt.Printf("gateway_outbound_queued_max %.0f\n", peak(queued))
	for _, h := range []string{"geofleet_ws_broadcast_duration_seconds", "geofleet_ws_client_write_duration_seconds"} {
		fmt.Printf("%s_ms p50=%.3f p99=%.3f p99.9=%.3f\n", strings.TrimSuffix(strings.TrimPrefix(h, "geofleet_ws_"), "_seconds"),
			1000*quantile(g0, g1, h, "", 0.5), 1000*quantile(g0, g1, h, "", 0.99), 1000*quantile(g0, g1, h, "", 0.999))
	}
	fmt.Printf("outbound_queue_size p50=%.0f p99=%.0f max_bucket=%.0f\n",
		quantile(g0, g1, "geofleet_ws_outbound_queue_size", "", 0.5), quantile(g0, g1, "geofleet_ws_outbound_queue_size", "", 0.99), quantile(g0, g1, "geofleet_ws_outbound_queue_size", "", 1))
	for _, st := range []string{"publish_to_store", "store_to_gateway", "gateway_queue"} {
		fmt.Printf("stage_%s_ms p50=%.2f p95=%.2f p99=%.2f p99.9=%.2f\n", st,
			1000*quantile(g0, g1, "geofleet_ws_stage_seconds", st, 0.5), 1000*quantile(g0, g1, "geofleet_ws_stage_seconds", st, 0.95),
			1000*quantile(g0, g1, "geofleet_ws_stage_seconds", st, 0.99), 1000*quantile(g0, g1, "geofleet_ws_stage_seconds", st, 0.999))
	}
}

func sorted(m map[string]int) string {
	var out []string
	for k, v := range m {
		out = append(out, fmt.Sprintf("%s=%d", k, v))
	}
	sort.Strings(out)
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, " ")
}

func peak(v []float64) float64 {
	m := 0.0
	for _, x := range v {
		m = max(m, x)
	}
	return m
}

type metricsSnap map[string]*dto.MetricFamily

func scrape(base string) metricsSnap {
	if base == "" {
		return nil
	}
	c := http.Client{Timeout: 3 * time.Second}
	res, err := c.Get(base + "/metrics")
	if err != nil {
		fmt.Fprintln(os.Stderr, "scrape:", err)
		return metricsSnap{}
	}
	defer res.Body.Close()
	tp := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := tp.TextToMetricFamilies(res.Body)
	if err != nil {
		fmt.Fprintln(os.Stderr, "scrape:", err)
		return metricsSnap{}
	}
	return fams
}

func sum(s metricsSnap, name string) float64 {
	f := s[name]
	if f == nil {
		return 0
	}
	var v float64
	for _, m := range f.Metric {
		v += m.GetCounter().GetValue() + m.GetGauge().GetValue()
	}
	return v
}

func label(m *dto.Metric) string {
	var parts []string
	for _, l := range m.Label {
		parts = append(parts, l.GetValue())
	}
	return strings.Join(parts, ",")
}

func perLabel(a, b metricsSnap, name string, secs float64) string {
	f := b[name]
	if f == nil {
		return "0"
	}
	before := map[string]float64{}
	if g := a[name]; g != nil {
		for _, m := range g.Metric {
			before[label(m)] = m.GetCounter().GetValue()
		}
	}
	var out []string
	for _, m := range f.Metric {
		d := m.GetCounter().GetValue() - before[label(m)]
		if d == 0 {
			continue
		}
		if secs > 0 {
			out = append(out, fmt.Sprintf("%s=%.0f", label(m), d/secs))
		} else {
			out = append(out, fmt.Sprintf("%s=%.0f", label(m), d))
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		return "0"
	}
	return strings.Join(out, " ")
}

func histOf(s metricsSnap, name, lv string) *dto.Histogram {
	f := s[name]
	if f == nil {
		return nil
	}
	for _, m := range f.Metric {
		if lv == "" || label(m) == lv {
			return m.Histogram
		}
	}
	return nil
}

func quantile(a, b metricsSnap, name, lv string, q float64) float64 {
	hb, ha := histOf(b, name, lv), histOf(a, name, lv)
	if hb == nil {
		return math.NaN()
	}
	prev := map[float64]float64{}
	total := float64(hb.GetSampleCount())
	if ha != nil {
		for _, bk := range ha.Bucket {
			prev[bk.GetUpperBound()] = float64(bk.GetCumulativeCount())
		}
		total -= float64(ha.GetSampleCount())
	}
	if total <= 0 {
		return math.NaN()
	}
	rank := q * total
	lo, below := 0.0, 0.0
	for _, bk := range hb.Bucket {
		hi := bk.GetUpperBound()
		c := float64(bk.GetCumulativeCount()) - prev[hi]
		if c >= rank {
			if c == below {
				return hi
			}
			return lo + (hi-lo)*(rank-below)/(c-below)
		}
		lo, below = hi, c
	}
	return math.Inf(1)
}
