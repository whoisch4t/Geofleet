package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type snap map[string]*dto.MetricFamily

type sample struct {
	lag, pending float64
	natsCPU      float64
	natsMem      float64
	ingestRSS    float64
	simRSS       float64
	vehicles     float64
}

func main() {
	ingest := flag.String("ingest", "http://localhost:9101", "ingest base URL")
	sim := flag.String("sim", "http://localhost:9102", "sim base URL, empty to skip")
	mon := flag.String("nats", "http://localhost:8222", "NATS monitoring URL")
	warmup := flag.Duration("warmup", 30*time.Second, "time to wait before measuring")
	window := flag.Duration("window", 60*time.Second, "measurement window")
	flag.Parse()

	time.Sleep(*warmup)
	i0, s0 := scrape(*ingest), scrape(*sim)
	start := time.Now()
	var ss []sample
	for time.Since(start) < *window {
		time.Sleep(time.Second)
		ss = append(ss, poll(*ingest, *sim, *mon))
	}
	i1, s1 := scrape(*ingest), scrape(*sim)
	secs := time.Since(start).Seconds()

	rate := func(a, b snap, name string) float64 { return (sum(b, name) - sum(a, name)) / secs }
	delta := func(a, b snap, name string) float64 { return sum(b, name) - sum(a, name) }

	fmt.Printf("window_s %.1f\n", secs)
	if *sim != "" {
		fmt.Printf("sim_sent_per_s %.0f\nsim_acked_per_s %.0f\n", rate(s0, s1, "sim_messages_sent_total"), rate(s0, s1, "sim_messages_acked_total"))
		fmt.Printf("sim_publish_errors %.0f\nsim_skipped %.0f\nsim_duplicates %.0f\n",
			delta(s0, s1, "sim_publish_errors_total"), delta(s0, s1, "sim_messages_skipped_total"), delta(s0, s1, "sim_messages_duplicate_total"))
		fmt.Printf("sim_route_requests %.0f\nsim_route_errors %s\n", delta(s0, s1, "sim_route_requests_total"), labels(s0, s1, "sim_route_errors_total"))
		fmt.Printf("sim_faults %s\n", labels(s0, s1, "sim_faults_injected_total"))
		fmt.Printf("sim_cpu_cores %.2f\n", delta(s0, s1, "process_cpu_seconds_total")/secs)
	}
	fmt.Printf("ingest_received_per_s %.0f\ningest_applied_per_s %.0f\n", rate(i0, i1, "ingest_messages_received_total"), rate(i0, i1, "ingest_messages_applied_total"))
	fmt.Printf("ingest_rejected %s\n", labels(i0, i1, "ingest_messages_rejected_total"))
	fmt.Printf("ingest_retried %.0f\ningest_dead %.0f\ningest_dropped %.0f\ningest_ack_errors %.0f\n",
		delta(i0, i1, "ingest_messages_retried_total"), delta(i0, i1, "ingest_messages_dead_total"),
		delta(i0, i1, "ingest_messages_dropped_total"), delta(i0, i1, "ingest_ack_errors_total"))
	n := delta(i0, i1, "ingest_batch_size_count")
	fmt.Printf("batch_mean %.1f\nbatches_per_s %.0f\n", delta(i0, i1, "ingest_batch_size_sum")/max(n, 1), n/secs)
	for _, q := range []float64{0.5, 0.95, 0.99, 0.999} {
		fmt.Printf("latency_p%s_ms %.2f\n", strings.TrimPrefix(fmt.Sprint(q*100), "0"), 1000*quantile(i0, i1, "ingest_latency_seconds", q))
	}
	for _, q := range []float64{0.5, 0.99, 0.999} {
		fmt.Printf("delivery_p%s_ms %.2f\n", strings.TrimPrefix(fmt.Sprint(q*100), "0"), 1000*quantile(i0, i1, "ingest_delivery_seconds", q))
	}
	fmt.Printf("batch_duration_p99_ms %.3f\n", 1000*quantile(i0, i1, "ingest_processing_duration_seconds", 0.99))
	fmt.Printf("ingest_cpu_cores %.2f\n", delta(i0, i1, "process_cpu_seconds_total")/secs)

	pick := func(f func(sample) float64) (mean, peak float64) {
		for _, s := range ss {
			v := f(s)
			mean += v
			peak = max(peak, v)
		}
		return mean / float64(len(ss)), peak
	}
	lm, lp := pick(func(s sample) float64 { return s.lag })
	pm, pp := pick(func(s sample) float64 { return s.pending })
	cm, cp := pick(func(s sample) float64 { return s.natsCPU })
	_, mp := pick(func(s sample) float64 { return s.natsMem })
	_, ir := pick(func(s sample) float64 { return s.ingestRSS })
	_, sr := pick(func(s sample) float64 { return s.simRSS })
	vm, vp := pick(func(s sample) float64 { return s.vehicles })
	fmt.Printf("consumer_lag_mean %.0f\nconsumer_lag_max %.0f\nack_pending_mean %.0f\nack_pending_max %.0f\n", lm, lp, pm, pp)
	fmt.Printf("nats_cpu_cores_mean %.2f\nnats_cpu_cores_max %.2f\nnats_rss_mb_max %.0f\n", cm/100, cp/100, mp/1e6)
	fmt.Printf("ingest_rss_mb_max %.0f\nsim_rss_mb_max %.0f\n", ir/1e6, sr/1e6)
	fmt.Printf("index_vehicles_mean %.0f\nindex_vehicles_max %.0f\n", vm, vp)
	stream(*mon)
}

func scrape(base string) snap {
	if base == "" {
		return snap{}
	}
	res, err := http.Get(base + "/metrics")
	if err != nil {
		fail(err)
	}
	defer res.Body.Close()
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(res.Body)
	if err != nil {
		fail(err)
	}
	return fams
}

func sum(s snap, name string) float64 {
	for _, suf := range []string{"_count", "_sum"} {
		if h := hist(s, strings.TrimSuffix(name, suf)); h != nil && strings.HasSuffix(name, suf) {
			if suf == "_count" {
				return float64(h.GetSampleCount())
			}
			return h.GetSampleSum()
		}
	}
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

func labels(a, b snap, name string) string {
	f := b[name]
	if f == nil {
		return "-"
	}
	before := map[string]float64{}
	if g := a[name]; g != nil {
		for _, m := range g.Metric {
			before[key(m)] = m.Counter.GetValue()
		}
	}
	var out []string
	for _, m := range f.Metric {
		if d := m.Counter.GetValue() - before[key(m)]; d != 0 {
			out = append(out, fmt.Sprintf("%s=%.0f", key(m), d))
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		return "0"
	}
	return strings.Join(out, " ")
}

func key(m *dto.Metric) string {
	var parts []string
	for _, l := range m.Label {
		parts = append(parts, l.GetValue())
	}
	return strings.Join(parts, ",")
}

func quantile(a, b snap, name string, q float64) float64 {
	hb, ha := hist(b, name), hist(a, name)
	if hb == nil {
		return math.NaN()
	}
	prev := map[float64]float64{}
	if ha != nil {
		for _, bk := range ha.Bucket {
			prev[bk.GetUpperBound()] = float64(bk.GetCumulativeCount())
		}
	}
	total := float64(hb.GetSampleCount())
	if ha != nil {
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

func hist(s snap, name string) *dto.Histogram {
	f := s[name]
	if f == nil || len(f.Metric) == 0 {
		return nil
	}
	return f.Metric[0].Histogram
}

func poll(ingest, sim, mon string) sample {
	i := scrape(ingest)
	s := sample{
		lag:       sum(i, "nats_consumer_lag"),
		pending:   sum(i, "nats_consumer_ack_pending"),
		ingestRSS: sum(i, "process_resident_memory_bytes"),
		vehicles:  sum(i, "ingest_index_vehicles"),
	}
	if sim != "" {
		s.simRSS = sum(scrape(sim), "process_resident_memory_bytes")
	}
	var v struct {
		CPU float64 `json:"cpu"`
		Mem float64 `json:"mem"`
	}
	if get(mon+"/varz", &v) == nil {
		s.natsCPU, s.natsMem = v.CPU, v.Mem
	}
	return s
}

func stream(mon string) {
	var j struct {
		Accounts []struct {
			Streams []struct {
				Name  string `json:"name"`
				State struct {
					Msgs    uint64 `json:"messages"`
					Bytes   uint64 `json:"bytes"`
					LastSeq uint64 `json:"last_seq"`
				} `json:"state"`
				Consumers []struct {
					Name     string `json:"name"`
					Pending  uint64 `json:"num_pending"`
					AckPend  uint64 `json:"num_ack_pending"`
					Redeliv  uint64 `json:"num_redelivered"`
					AckFloor struct {
						Stream uint64 `json:"stream_seq"`
					} `json:"ack_floor"`
				} `json:"consumer_detail"`
			} `json:"stream_detail"`
		} `json:"account_details"`
	}
	if err := get(mon+"/jsz?consumers=true", &j); err != nil {
		fmt.Println("stream unavailable:", err)
		return
	}
	for _, a := range j.Accounts {
		for _, s := range a.Streams {
			fmt.Printf("stream %s msgs=%d bytes=%d last_seq=%d\n", s.Name, s.State.Msgs, s.State.Bytes, s.State.LastSeq)
			for _, c := range s.Consumers {
				fmt.Printf("  consumer %s pending=%d ack_pending=%d redelivered=%d ack_floor=%d\n", c.Name, c.Pending, c.AckPend, c.Redeliv, c.AckFloor.Stream)
			}
		}
	}
}

func get(url string, v any) error {
	c := http.Client{Timeout: 3 * time.Second}
	res, err := c.Get(url)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	return json.NewDecoder(res.Body).Decode(v)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
