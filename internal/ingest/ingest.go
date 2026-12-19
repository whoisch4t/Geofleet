package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/pb"
	"geofleet/internal/position"
)

type Config struct {
	Durable    string
	Batch      int
	AckWait    time.Duration
	MaxDeliver int
	Backoff    time.Duration
}

func Defaults(durable string) Config {
	return Config{Durable: durable, Batch: 1024, AckWait: 30 * time.Second, MaxDeliver: 20, Backoff: time.Second}
}

type Ingest struct {
	js   jetstream.JetStream
	cons jetstream.Consumer
	idx  *geo.Index
	cfg  Config
	m    *metrics
	log  *slog.Logger
	msg  pb.Position
	ps   []geo.Position
	ok   []jetstream.Msg
	at   []time.Time
	sum  atomic.Uint64
}

func New(ctx context.Context, js jetstream.JetStream, idx *geo.Index, cfg Config, r prometheus.Registerer, log *slog.Logger) (*Ingest, error) {
	if cfg.Durable == "" || cfg.Batch < 1 || cfg.MaxDeliver < 1 {
		return nil, fmt.Errorf("ingest: invalid config %+v", cfg)
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, bus.Stream, jetstream.ConsumerConfig{
		Durable:       cfg.Durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       cfg.AckWait,
		MaxDeliver:    cfg.MaxDeliver,
		MaxAckPending: 64 * cfg.Batch,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("ingest: consumer %s: %w", cfg.Durable, err)
	}
	return &Ingest{js: js, cons: cons, idx: idx, cfg: cfg, m: newMetrics(r), log: log}, nil
}

func (g *Ingest) Run(ctx context.Context) error {
	ch := make(chan jetstream.Msg, 2*g.cfg.Batch)
	cc, err := g.cons.Consume(func(m jetstream.Msg) { ch <- m }, jetstream.PullMaxMessages(2*g.cfg.Batch))
	if err != nil {
		return fmt.Errorf("ingest: consume: %w", err)
	}
	defer cc.Stop()
	go g.watch(ctx)

	buf := make([]jetstream.Msg, 0, g.cfg.Batch)
	for {
		select {
		case <-ctx.Done():
			return nil
		case m := <-ch:
			buf = append(buf[:0], m)
		}
	fill:
		for len(buf) < g.cfg.Batch {
			select {
			case m := <-ch:
				buf = append(buf, m)
			default:
				break fill
			}
		}
		g.handle(ctx, buf)
	}
}

func (g *Ingest) handle(ctx context.Context, batch []jetstream.Msg) {
	start := time.Now()
	g.ps, g.ok, g.at = g.ps[:0], g.ok[:0], g.at[:0]
	g.m.received.Add(float64(len(batch)))
	for _, m := range batch {
		meta, err := m.Metadata()
		if err == nil && meta.NumDelivered > 1 {
			g.m.retried.Inc()
		}
		p, reason := position.Decode(m.Data(), &g.msg)
		if reason != "" {
			g.dead(ctx, m, meta, reason)
			continue
		}
		g.ps = append(g.ps, p)
		g.ok = append(g.ok, m)
		if meta != nil {
			g.at = append(g.at, meta.Timestamp)
		}
	}

	applied, invalid := g.idx.Apply(g.ps)
	if invalid > 0 {
		g.log.Error("index rejected positions that passed validation", "count", invalid)
		g.m.rejected.WithLabelValues("index").Add(float64(invalid))
	}
	g.m.applied.Add(float64(applied))
	g.sum.Add(uint64(applied))
	if stale := len(g.ps) - applied - invalid; stale > 0 {
		g.m.rejected.WithLabelValues("stale").Add(float64(stale))
	}
	for _, m := range g.ok {
		if err := m.Ack(); err != nil {
			g.m.ackErrors.Inc()
		}
	}

	now := time.Now()
	for _, p := range g.ps {
		g.m.latency.Observe(now.Sub(p.Time).Seconds())
	}
	for _, at := range g.at {
		g.m.delivery.Observe(now.Sub(at).Seconds())
	}
	g.m.batch.Observe(float64(len(batch)))
	g.m.duration.Observe(now.Sub(start).Seconds())
}

func (g *Ingest) dead(ctx context.Context, m jetstream.Msg, meta *jetstream.MsgMetadata, reason string) {
	g.m.rejected.WithLabelValues(reason).Inc()
	out := nats.NewMsg(bus.DeadSubj)
	out.Data = m.Data()
	out.Header.Set("Geofleet-Reason", reason)
	out.Header.Set("Geofleet-Subject", m.Subject())
	var opts []jetstream.PublishOpt
	if meta != nil {
		seq := strconv.FormatUint(meta.Sequence.Stream, 10)
		out.Header.Set("Geofleet-Stream-Seq", seq)
		opts = append(opts, jetstream.WithMsgID("dlq-"+seq))
	}
	_, err := g.js.PublishMsg(ctx, out, opts...)
	if err == nil {
		g.m.dead.Inc()
		g.term(m)
		return
	}
	if meta != nil && meta.NumDelivered >= uint64(g.cfg.MaxDeliver) {
		g.log.Error("dead-letter publish failed on the last delivery, dropping", "reason", reason, "err", err)
		g.m.dropped.Inc()
		g.term(m)
		return
	}
	g.log.Warn("dead-letter publish failed, will retry", "reason", reason, "err", err)
	if err := m.NakWithDelay(g.cfg.Backoff); err != nil {
		g.m.ackErrors.Inc()
	}
}

func (g *Ingest) term(m jetstream.Msg) {
	if err := m.Term(); err != nil {
		g.m.ackErrors.Inc()
	}
}

func (g *Ingest) watch(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var last uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		total := g.sum.Load()
		g.m.rate.Set(float64(total - last))
		last = total
		g.m.vehicles.Set(float64(g.idx.Len()))
		info, err := g.cons.Info(ctx)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				g.log.Warn("consumer info", "err", err)
			}
			continue
		}
		g.m.lag.Set(float64(info.NumPending))
		g.m.pending.Set(float64(info.NumAckPending))
	}
}
