package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"geofleet/internal/bus"
	"geofleet/internal/sim"
)

func main() {
	url := flag.String("nats", env("NATS_URL", nats.DefaultURL), "NATS server URL")
	osrm := flag.String("osrm", env("OSRM_URL", "http://localhost:5000"), "OSRM base URL")
	var c sim.Config
	flag.StringVar(&c.Producer, "name", "sim1", "producer name: owns its vehicle IDs and epoch")
	flag.IntVar(&c.Vehicles, "vehicles", 1000, "number of vehicles")
	flag.DurationVar(&c.Interval, "interval", time.Second, "time between two positions of one vehicle")
	flag.Float64Var(&c.Speed, "speed", 1, "simulated seconds per real second")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for start points and destinations")
	flag.IntVar(&c.Workers, "workers", 32, "concurrent OSRM requests")
	flag.DurationVar(&c.Backoff, "backoff", 30*time.Second, "longest wait between route retries")
	flag.Float64Var(&c.Faults, "faults", 0, "share of positions followed by a duplicate, stale or invalid copy, for load tests")
	addr := flag.String("http", ":9102", "metrics address")
	flag.Parse()
	c.Box = sim.Istanbul

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log, *url, *osrm, *addr, c); err != nil {
		log.Error("sim stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, url, osrm, addr string, c sim.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(url,
		nats.Name("geofleet-sim-"+c.Producer),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(250*time.Millisecond),
		nats.ReconnectBufSize(64<<20),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { log.Warn("nats disconnected", "err", err) }),
		nats.ReconnectHandler(func(c *nats.Conn) { log.Info("nats reconnected", "url", c.ConnectedUrl()) }),
	)
	if err != nil {
		return err
	}
	defer nc.Drain()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	n, err := sim.Consumers(ctx, js)
	if err != nil {
		return fmt.Errorf("%w (start ingest first: it creates the stream)", err)
	}
	if n == 0 {
		return errors.New("no consumer on the stream: with interest retention every position would be discarded")
	}
	epoch, err := bus.Epoch(ctx, js, c.Producer)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	router := &sim.Router{Base: osrm, Client: &http.Client{Timeout: 10 * time.Second}}
	f, err := sim.New(nc, router, epoch, c, reg, log)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	hs := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
			stop()
		}
	}()
	defer hs.Close()

	log.Info("sim running", "producer", c.Producer, "epoch", epoch, "vehicles", c.Vehicles, "interval", c.Interval, "speed", c.Speed)
	return f.Run(ctx)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
