package gateway

import "github.com/prometheus/client_golang/prometheus"

type metrics struct {
	active     prometheus.Gauge
	conns      prometheus.Counter
	refused    *prometheus.CounterVec
	sent       prometheus.Counter
	delivered  prometheus.Counter
	received   prometheus.Counter
	dropped    prometheus.Counter
	coalesced  prometheus.Counter
	slow       prometheus.Counter
	queueSize  prometheus.Histogram
	queued     prometheus.Gauge
	broadcast  prometheus.Histogram
	write      prometheus.Histogram
	cells      prometheus.Gauge
	interval   prometheus.Gauge
	members    prometheus.Gauge
	queueStage prometheus.Observer
	reconnects prometheus.Counter
	positions  *prometheus.CounterVec
	stage      *prometheus.HistogramVec
	requests   *prometheus.CounterVec
	closed     *prometheus.CounterVec
}

func newMetrics(r prometheus.Registerer) *metrics {
	lat := prometheus.ExponentialBuckets(1e-5, 1.15, 120)
	m := &metrics{
		active: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "geofleet_ws_connections_active", Help: "Open WebSocket connections.",
		}),
		conns: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_connections_total", Help: "WebSocket connections accepted.",
		}),
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "geofleet_ws_connections_refused_total", Help: "Upgrade requests refused, by reason.",
		}, []string{"reason"}),
		sent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_messages_sent_total", Help: "WebSocket messages written to clients, of any type.",
		}),
		delivered: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_vehicle_events_sent_total", Help: "Vehicle positions and left events written to clients.",
		}),
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_messages_received_total", Help: "WebSocket messages read from clients.",
		}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_messages_dropped_total", Help: "Vehicle positions not queued because a client queue was full.",
		}),
		coalesced: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_messages_coalesced_total", Help: "Queued vehicle events replaced by a newer event for the same vehicle.",
		}),
		slow: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_slow_clients_disconnected_total", Help: "Clients closed because their queue stayed full or a write timed out.",
		}),
		queueSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "geofleet_ws_outbound_queue_size", Help: "Vehicles queued for a client when its writer takes a batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 16),
		}),
		queued: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "geofleet_ws_outbound_queued", Help: "Vehicle events queued across all clients, sampled every second.",
		}),
		broadcast: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "geofleet_ws_broadcast_duration_seconds", Help: "Time to apply one position and queue it to every interested client.",
			Buckets: lat,
		}),
		write: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "geofleet_ws_client_write_duration_seconds", Help: "Time of one WebSocket write.",
			Buckets: lat,
		}),
		cells: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "geofleet_ws_subscription_cells", Help: "Distinct H3 cells with at least one subscribed client.",
		}),
		interval: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "geofleet_ws_write_interval_seconds", Help: "Current minimum time between two writes to one client.",
		}),
		members: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "geofleet_ws_members", Help: "Vehicles inside a client's viewport, summed over all clients, sampled every second.",
		}),
		reconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "geofleet_ws_nats_reconnects_total", Help: "Reconnections of the gateway's NATS connection.",
		}),
		positions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "geofleet_ws_positions_total", Help: "Positions consumed from JetStream, by outcome.",
		}, []string{"outcome"}),
		stage: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "geofleet_ws_stage_seconds", Help: "Latency of one pipeline stage.",
			Buckets: prometheus.ExponentialBuckets(1e-5, 1.1, 200),
		}, []string{"stage"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "geofleet_ws_requests_total", Help: "Client requests, by result.",
		}, []string{"result"}),
		closed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "geofleet_ws_connections_closed_total", Help: "Closed connections, by reason.",
		}, []string{"reason"}),
	}
	m.queueStage = m.stage.WithLabelValues("gateway_queue")
	r.MustRegister(m.active, m.conns, m.refused, m.sent, m.delivered, m.received, m.dropped,
		m.coalesced, m.slow, m.queueSize, m.queued, m.broadcast, m.write, m.cells, m.interval, m.members, m.reconnects,
		m.positions, m.stage, m.requests, m.closed)
	return m
}
