package sim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"geofleet/internal/bus"
	"geofleet/internal/pb"
)

type Box struct{ South, West, North, East float64 }

var Istanbul = Box{South: 40.97, West: 28.90, North: 41.10, East: 29.10}

type Config struct {
	Producer string
	Vehicles int
	Interval time.Duration
	Speed    float64
	Box      Box
	Seed     uint64
	Workers  int
	Backoff  time.Duration
	Faults   float64
}

type vehicle struct {
	id     string
	seq    uint64
	rng    *rand.Rand
	route  Route
	t0     float64
	pos    LatLng
	placed bool
	busy   bool
	fails  int
	retry  time.Duration
}

type job struct {
	i        int
	from, to LatLng
}

type result struct {
	i int
	r Route
	e error
}

type Fleet struct {
	cfg     Config
	js      jetstream.JetStream
	router  *Router
	epoch   uint64
	subj    string
	vs      []vehicle
	jobs    chan job
	results chan result
	m       *simMetrics
	log     *slog.Logger
	start   time.Time
	sent    int64
	rng     *rand.Rand
}

func New(nc *nats.Conn, router *Router, epoch uint64, cfg Config, r prometheus.Registerer, log *slog.Logger) (*Fleet, error) {
	if cfg.Producer == "" || cfg.Vehicles < 1 || cfg.Interval <= 0 || cfg.Speed <= 0 || cfg.Workers < 1 || epoch == 0 || cfg.Faults < 0 || cfg.Faults > 1 {
		return nil, fmt.Errorf("sim: invalid config %+v epoch %d", cfg, epoch)
	}
	m := newSimMetrics(r)
	js, err := jetstream.New(nc,
		jetstream.WithPublishAsyncMaxPending(4096),
		jetstream.WithPublishAsyncAckHandler(func(_ jetstream.JetStream, _ *nats.Msg, a *jetstream.PubAck) {
			if a.Duplicate {
				m.dup.Inc()
			}
			m.acked.Inc()
		}),
		jetstream.WithPublishAsyncErrHandler(func(_ jetstream.JetStream, _ *nats.Msg, err error) {
			m.failed.Inc()
			log.Warn("publish failed", "err", err)
		}),
	)
	if err != nil {
		return nil, err
	}
	f := &Fleet{
		cfg:     cfg,
		js:      js,
		router:  router,
		epoch:   epoch,
		subj:    bus.Subject(cfg.Producer),
		vs:      make([]vehicle, cfg.Vehicles),
		jobs:    make(chan job, cfg.Vehicles),
		results: make(chan result, cfg.Vehicles),
		m:       m,
		log:     log,
		rng:     rand.New(rand.NewPCG(cfg.Seed, 1<<62)),
	}
	width := len(strconv.Itoa(cfg.Vehicles - 1))
	for i := range f.vs {
		f.vs[i] = vehicle{
			id:  fmt.Sprintf("%s-%0*d", cfg.Producer, width, i),
			rng: rand.New(rand.NewPCG(cfg.Seed, uint64(i))),
		}
	}
	return f, nil
}

func Consumers(ctx context.Context, js jetstream.JetStream) (int, error) {
	s, err := js.Stream(ctx, bus.Stream)
	if err != nil {
		return 0, fmt.Errorf("sim: stream %s: %w", bus.Stream, err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.State.Consumers, nil
}

func (f *Fleet) Run(ctx context.Context) error {
	wctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	for range f.cfg.Workers {
		wg.Go(func() { f.work(wctx) })
	}
	defer func() {
		stop()
		wg.Wait()
	}()

	f.start = time.Now()
	for i := range f.vs {
		f.request(i, f.random(i))
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return f.flush()
		case res := <-f.results:
			f.done(res)
		case <-tick.C:
			f.due()
		}
	}
}

func (f *Fleet) flush() error {
	var err error
	select {
	case <-f.js.PublishAsyncComplete():
	case <-time.After(10 * time.Second):
		err = fmt.Errorf("sim: %d publishes still pending at shutdown", f.js.PublishAsyncPending())
	}
	f.log.Info("sim totals", "epoch", f.epoch, "sent", val(f.m.sent), "acked", val(f.m.acked),
		"duplicate", val(f.m.dup), "failed", val(f.m.failed), "skipped", val(f.m.skipped))
	return err
}

func val(c prometheus.Counter) float64 {
	var m dto.Metric
	if c.Write(&m) != nil {
		return -1
	}
	return m.GetCounter().GetValue()
}

func (f *Fleet) work(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-f.jobs:
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			r, err := f.router.Route(rctx, j.from, j.to)
			cancel()
			f.results <- result{i: j.i, r: r, e: err}
		}
	}
}

func (f *Fleet) random(i int) LatLng {
	b, rng := f.cfg.Box, f.vs[i].rng
	return LatLng{b.South + rng.Float64()*(b.North-b.South), b.West + rng.Float64()*(b.East-b.West)}
}

func (f *Fleet) request(i int, from LatLng) {
	f.vs[i].busy = true
	f.m.requests.Inc()
	f.jobs <- job{i: i, from: from, to: f.random(i)}
}

func (f *Fleet) now() time.Duration { return time.Since(f.start) }

func (f *Fleet) clock() float64 { return f.now().Seconds() * f.cfg.Speed }

func (f *Fleet) done(res result) {
	v := &f.vs[res.i]
	v.busy = false
	if res.e != nil {
		reason := "unavailable"
		if errors.Is(res.e, ErrNoRoute) {
			reason = "no_route"
		}
		f.m.routeErrs.WithLabelValues(reason).Inc()
		v.fails++
		v.retry = f.now() + min(f.cfg.Backoff, time.Duration(1<<min(v.fails, 10))*50*time.Millisecond)
		if v.fails == 1 || v.fails%100 == 0 {
			f.log.Warn("route failed", "vehicle", v.id, "fails", v.fails, "err", res.e)
		}
		return
	}
	v.fails = 0
	v.route = res.r
	v.t0 = f.clock()
	if !v.placed {
		v.pos = res.r.Pts[0]
		v.placed = true
		f.m.placed.Inc()
	}
}

func (f *Fleet) due() {
	n := int64(len(f.vs))
	target := int64(f.now() * time.Duration(n) / f.cfg.Interval)
	if behind := target - f.sent; behind > n {
		f.m.skipped.Add(float64(behind - n))
		f.sent = target - n
	}
	for ; f.sent < target; f.sent++ {
		f.emit(int(f.sent % n))
	}
	f.m.pending.Set(float64(f.js.PublishAsyncPending()))
}

func (f *Fleet) emit(i int) {
	v := &f.vs[i]
	idle := !v.busy && f.now() >= v.retry
	if !v.placed {
		if idle {
			f.request(i, f.random(i))
		}
		return
	}
	if v.route.Pts != nil {
		el := f.clock() - v.t0
		v.pos = v.route.Pos(el)
		if el >= v.route.Duration() {
			v.route = Route{}
		}
	}
	if v.route.Pts == nil && idle {
		f.request(i, v.pos)
	}
	v.seq++
	f.publish(v)
}

func (f *Fleet) publish(v *vehicle) {
	if !f.send(v.id, v.pos, v.seq, "") {
		return
	}
	if f.cfg.Faults == 0 || f.rng.Float64() >= f.cfg.Faults {
		return
	}
	k := f.rng.IntN(3)
	switch {
	case k == 0:
		f.send(v.id, v.pos, v.seq, "dup")
	case k == 1 && v.seq > 1:
		f.send(v.id, LatLng{v.pos.Lat + 0.001, v.pos.Lng}, v.seq-1, "stale")
	case k == 2:
		f.send(v.id, LatLng{91, v.pos.Lng}, v.seq, "invalid")
	default:
		return
	}
	f.m.faults.WithLabelValues([]string{"dup", "stale", "invalid"}[k]).Inc()
}

func (f *Fleet) send(id string, p LatLng, seq uint64, fault string) bool {
	b, err := proto.Marshal(&pb.Position{
		VehicleId:    id,
		Lat:          p.Lat,
		Lng:          p.Lng,
		Epoch:        f.epoch,
		Seq:          seq,
		TimeUnixNano: time.Now().UnixNano(),
	})
	if err != nil {
		f.m.failed.Inc()
		return false
	}
	msg := &nats.Msg{Subject: f.subj, Data: b}
	mid := id + ":" + strconv.FormatUint(f.epoch, 10) + ":" + strconv.FormatUint(seq, 10)
	if fault != "" {
		mid += ":" + fault
	}
	if _, err := f.js.PublishMsgAsync(msg, jetstream.WithMsgID(mid)); err != nil {
		f.m.failed.Inc()
		return false
	}
	f.m.sent.Inc()
	return true
}
