package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/ingest"
)

func main() {
	url := flag.String("nats", env("NATS_URL", nats.DefaultURL), "NATS server URL")
	name := flag.String("name", "ingest", "durable consumer name, one per ingest instance")
	res := flag.Int("res", 9, "H3 resolution of the index")
	batch := flag.Int("batch", 1024, "maximum messages per Apply")
	addr := flag.String("http", ":9101", "metrics and query address")
	maxAge := flag.Duration("max-age", time.Hour, "stream retention limit")
	maxBytes := flag.Int64("max-bytes", 2<<30, "stream size limit")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log, *url, *name, *res, *batch, *addr, bus.Config{MaxAge: *maxAge, MaxBytes: *maxBytes, Replicas: 1}); err != nil {
		log.Error("ingest stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, url, name string, res, batch int, addr string, bc bus.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(url,
		nats.Name("geofleet-ingest-"+name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(250*time.Millisecond),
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
	if err := bus.Setup(ctx, js, bc); err != nil {
		return err
	}
	idx, err := geo.New(res)
	if err != nil {
		return err
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	cfg := ingest.Defaults(name)
	cfg.Batch = batch
	g, err := ingest.New(ctx, js, idx, cfg, reg, log)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !nc.IsConnected() {
			http.Error(w, "nats disconnected", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /nearest", func(w http.ResponseWriter, r *http.Request) { nearest(w, r, idx) })
	hs := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
			stop()
		}
	}()
	defer hs.Close()

	log.Info("ingest running", "nats", url, "consumer", name, "res", res, "http", addr)
	return g.Run(ctx)
}

func nearest(w http.ResponseWriter, r *http.Request, idx *geo.Index) {
	q := r.URL.Query()
	lat, err1 := strconv.ParseFloat(q.Get("lat"), 64)
	lng, err2 := strconv.ParseFloat(q.Get("lng"), 64)
	k, err3 := strconv.Atoi(q.Get("k"))
	radius, err4 := strconv.ParseFloat(q.Get("radius"), 64)
	if err := errors.Join(err1, err2, err3, err4); err != nil || k > 1000 {
		http.Error(w, "want lat, lng, k <= 1000 and radius in metres", http.StatusBadRequest)
		return
	}
	ms, err := idx.Nearest(lat, lng, k, radius)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"vehicles": idx.Len(), "matches": ms})
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
