package ingest

import (
	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	received  prometheus.Counter
	applied   prometheus.Counter
	rejected  *prometheus.CounterVec
	retried   prometheus.Counter
	dead      prometheus.Counter
	dropped   prometheus.Counter
	ackErrors prometheus.Counter
	batch     prometheus.Histogram
	duration  prometheus.Histogram
	latency   prometheus.Histogram
	delivery  prometheus.Histogram
	rate      prometheus.Gauge
	vehicles  prometheus.Gauge
	lag       prometheus.Gauge
	pending   prometheus.Gauge
}

func newMetrics(r prometheus.Registerer) *metrics {
	m := &metrics{
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_messages_received_total",
			Help: "Messages delivered by JetStream, redeliveries included.",
		}),
		applied: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_messages_applied_total",
			Help: "Positions that changed the index.",
		}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_messages_rejected_total",
			Help: "Messages that did not change the index, by reason.",
		}, []string{"reason"}),
		retried: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_messages_retried_total",
			Help: "Deliveries of a message JetStream had delivered before.",
		}),
		dead: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_messages_dead_total",
			Help: "Invalid messages copied to the dead-letter stream.",
		}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_messages_dropped_total",
			Help: "Invalid messages terminated after the dead-letter publish kept failing.",
		}),
		ackErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_ack_errors_total",
			Help: "Acks that could not be sent.",
		}),
		batch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_batch_size",
			Help:    "Messages handled per batch.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 14),
		}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_processing_duration_seconds",
			Help:    "Time to decode, apply and ack one batch.",
			Buckets: prometheus.ExponentialBuckets(1e-5, 1.25, 60),
		}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_latency_seconds",
			Help:    "Producer timestamp to applied in the index.",
			Buckets: prometheus.ExponentialBuckets(1e-4, 1.1, 150),
		}),
		delivery: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_delivery_seconds",
			Help:    "JetStream storage timestamp to applied in the index.",
			Buckets: prometheus.ExponentialBuckets(1e-4, 1.1, 150),
		}),
		rate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingest_updates_per_second",
			Help: "Applied positions over the last second.",
		}),
		vehicles: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingest_index_vehicles",
			Help: "Vehicles in the index.",
		}),
		lag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nats_consumer_lag",
			Help: "Messages in the stream not yet delivered to this consumer.",
		}),
		pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "nats_consumer_ack_pending",
			Help: "Messages delivered to this consumer and not acked yet.",
		}),
	}
	r.MustRegister(m.received, m.applied, m.rejected, m.retried, m.dead, m.dropped,
		m.ackErrors, m.batch, m.duration, m.latency, m.delivery, m.rate, m.vehicles, m.lag, m.pending)
	return m
}
