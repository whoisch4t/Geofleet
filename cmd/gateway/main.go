package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"geofleet/internal/gateway"
)

func main() {
	d := gateway.Defaults()
	url := flag.String("nats", env("NATS_URL", nats.DefaultURL), "NATS server URL")
	addr := flag.String("addr", ":8080", "WebSocket address, served at /ws")
	metrics := flag.String("http", ":9103", "metrics and health address")
	cert := flag.String("tls-cert", "", "TLS certificate file for wss")
	key := flag.String("tls-key", "", "TLS key file for wss")
	origins := flag.String("origins", "", "comma separated allowed Origin host patterns")
	flag.IntVar(&d.Res, "res", d.Res, "H3 resolution of subscriptions and of the gateway index")
	flag.IntVar(&d.MaxCells, "max-cells", d.MaxCells, "maximum cells in one viewport")
	flag.IntVar(&d.Queue, "queue", d.Queue, "outbound queue capacity per client, in vehicles")
	flag.IntVar(&d.MaxMembers, "max-members", d.MaxMembers, "maximum vehicles tracked inside viewports, summed over all clients")
	flag.DurationVar(&d.Stall, "stall", d.Stall, "close a client whose queue stays full this long")
	flag.DurationVar(&d.WriteTimeout, "write-timeout", d.WriteTimeout, "close a client whose frame write blocks this long")
	flag.DurationVar(&d.Idle, "idle", d.Idle, "close a client that sends nothing for this long")
	flag.DurationVar(&d.PingEvery, "ping-every", d.PingEvery, "server ping interval")
	flag.DurationVar(&d.PingTimeout, "ping-timeout", d.PingTimeout, "pong deadline")
	flag.IntVar(&d.MaxConns, "max-conns", d.MaxConns, "maximum connections")
	flag.IntVar(&d.MaxPerUser, "max-conns-per-user", d.MaxPerUser, "maximum connections per token")
	flag.DurationVar(&d.ConsumerIdle, "consumer-idle", d.ConsumerIdle, "inactive threshold of the ordered consumer")
	flag.DurationVar(&d.Flush, "flush", d.Flush, "minimum time between two writes to one client, 0 to write as soon as events are queued")
	flag.DurationVar(&d.FlushMax, "flush-max", d.FlushMax, "largest value the write interval may grow to while the gateway is behind the stream, 0 to keep it at -flush")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	tokens, err := gateway.ParseTokens(os.Getenv("GEOFLEET_WS_TOKENS"))
	if err != nil {
		log.Error("GEOFLEET_WS_TOKENS", "err", err)
		os.Exit(2)
	}
	if (*cert == "") != (*key == "") {
		log.Error("give both -tls-cert and -tls-key, or neither")
		os.Exit(2)
	}
	d.Tokens = tokens
	if *origins != "" {
		d.Origins = strings.Split(*origins, ",")
	}
	if err := run(log, *url, *addr, *metrics, *cert, *key, d); err != nil {
		log.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, url, addr, metrics, cert, key string, cfg gateway.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(url, nats.Name("geofleet-gateway"), nats.MaxReconnects(-1), nats.ReconnectWait(250*time.Millisecond))
	if err != nil {
		return err
	}
	defer nc.Close()
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	g, err := gateway.New(nc, cfg, reg, log)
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
		if g.Closing() {
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok\n"))
	})
	ms := &http.Server{Addr: metrics, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ws := &http.Server{Addr: addr, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			http.NotFound(w, r)
			return
		}
		g.ServeHTTP(w, r)
	}), ReadHeaderTimeout: 5 * time.Second, MaxHeaderBytes: 16 << 10}

	serve := func(name string, f func() error) {
		if err := f(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(name, "err", err)
			stop()
		}
	}
	go serve("metrics", ms.ListenAndServe)
	if cert != "" {
		go serve("websocket", func() error { return ws.ListenAndServeTLS(cert, key) })
	} else {
		log.Warn("serving ws:// without TLS: development only, tokens cross the network in clear text")
		go serve("websocket", ws.ListenAndServe)
	}
	defer ms.Close()
	defer ws.Close()

	log.Info("gateway running", "nats", url, "addr", addr, "tls", cert != "", "http", metrics, "users", len(cfg.Tokens), "res", cfg.Res, "queue", cfg.Queue, "flush", cfg.Flush, "flush-max", cfg.FlushMax)
	err = g.Run(ctx)
	log.Info("gateway closed all connections")
	return err
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
