package sim

import "github.com/prometheus/client_golang/prometheus"

type simMetrics struct {
	sent      prometheus.Counter
	acked     prometheus.Counter
	dup       prometheus.Counter
	failed    prometheus.Counter
	skipped   prometheus.Counter
	requests  prometheus.Counter
	routeErrs *prometheus.CounterVec
	faults    *prometheus.CounterVec
	placed    prometheus.Gauge
	pending   prometheus.Gauge
}

func newSimMetrics(r prometheus.Registerer) *simMetrics {
	m := &simMetrics{
		sent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_messages_sent_total",
			Help: "Positions handed to the NATS client.",
		}),
		acked: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_messages_acked_total",
			Help: "Positions JetStream acknowledged, duplicates included.",
		}),
		dup: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_messages_duplicate_total",
			Help: "Acks that JetStream marked as duplicate by Msg-Id.",
		}),
		failed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_publish_errors_total",
			Help: "Positions that were not stored by JetStream.",
		}),
		skipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_messages_skipped_total",
			Help: "Scheduled positions dropped because the publisher fell more than one round behind.",
		}),
		requests: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "sim_route_requests_total",
			Help: "Route requests sent to OSRM.",
		}),
		routeErrs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sim_route_errors_total",
			Help: "Failed route requests, by reason.",
		}, []string{"reason"}),
		faults: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sim_faults_injected_total",
			Help: "Extra faulty messages sent on purpose, by kind.",
		}, []string{"kind"}),
		placed: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "sim_vehicles_placed",
			Help: "Vehicles that have a position on the road network.",
		}),
		pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "sim_publish_pending",
			Help: "Async publishes waiting for a JetStream ack.",
		}),
	}
	r.MustRegister(m.sent, m.acked, m.dup, m.failed, m.skipped, m.requests, m.routeErrs, m.faults, m.placed, m.pending)
	return m
}
