package ingest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/jstest"
	"geofleet/internal/pb"
)

const subj = "positions.test"

type run struct {
	g    *Ingest
	idx  *geo.Index
	stop func()
}

func newIndex(t testing.TB) *geo.Index {
	idx, err := geo.New(9)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func start(t testing.TB, js jetstream.JetStream, idx *geo.Index, cfg Config) *run {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	g, err := New(ctx, js, idx, cfg, prometheus.NewRegistry(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := g.Run(ctx); err != nil {
			t.Error(err)
		}
	})
	r := &run{g: g, idx: idx}
	r.stop = sync.OnceFunc(func() { cancel(); wg.Wait() })
	t.Cleanup(r.stop)
	return r
}

func encode(t testing.TB, id string, lat, lng float64, epoch, seq uint64) []byte {
	b, err := proto.Marshal(&pb.Position{
		VehicleId:    id,
		Lat:          lat,
		Lng:          lng,
		Epoch:        epoch,
		Seq:          seq,
		TimeUnixNano: time.Now().UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func send(t testing.TB, js jetstream.JetStream, b []byte, opts ...jetstream.PublishOpt) *jetstream.PubAck {
	t.Helper()
	ack, err := js.Publish(context.Background(), subj, b, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return ack
}

func pos(t testing.TB, js jetstream.JetStream, id string, lat float64, epoch, seq uint64) {
	t.Helper()
	send(t, js, encode(t, id, lat, 29.0, epoch, seq))
}

func drained(t testing.TB, c jetstream.Consumer) {
	t.Helper()
	jstest.Wait(t, "consumer to drain", func() bool {
		info, err := c.Info(context.Background())
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0 && info.Delivered.Stream == info.AckFloor.Stream
	})
}

func count(c prometheus.Collector) int { return int(testutil.ToFloat64(c)) }

func rejected(g *Ingest, reason string) int {
	return count(g.m.rejected.WithLabelValues(reason))
}

func latest(t testing.TB, idx *geo.Index, id string, lat float64) geo.Match {
	t.Helper()
	ms, err := idx.Nearest(lat, 29.0, 1000, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range ms {
		if m.ID == id {
			return m
		}
	}
	t.Fatalf("%s not at lat %v", id, lat)
	return geo.Match{}
}

func setup(t testing.TB) (*jstest.Server, jetstream.JetStream) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	return s, js
}

func TestApplies(t *testing.T) {
	_, js := setup(t)
	r := start(t, js, newIndex(t), Defaults("t"))
	for seq := uint64(1); seq <= 5; seq++ {
		for v := range 3 {
			pos(t, js, fmt.Sprintf("v%d", v), 41+float64(seq)*0.001, 1, seq)
		}
	}
	drained(t, r.g.cons)
	if n := r.idx.Len(); n != 3 {
		t.Fatalf("Len = %d, want 3", n)
	}
	for v := range 3 {
		latest(t, r.idx, fmt.Sprintf("v%d", v), 41.005)
	}
	if got := count(r.g.m.received); got != 15 {
		t.Fatalf("received = %d, want 15", got)
	}
	if got := count(r.g.m.applied); got != 15 {
		t.Fatalf("applied = %d, want 15", got)
	}
}

func TestOrdering(t *testing.T) {
	_, js := setup(t)
	r := start(t, js, newIndex(t), Defaults("t"))
	pos(t, js, "a", 41.002, 1, 2)
	pos(t, js, "a", 41.001, 1, 1)
	pos(t, js, "a", 41.003, 1, 2)
	pos(t, js, "a", 41.004, 2, 1)
	pos(t, js, "a", 41.005, 1, 99)
	drained(t, r.g.cons)
	m := latest(t, r.idx, "a", 41.004)
	if m.Epoch != 2 || m.Seq != 1 {
		t.Fatalf("kept (%d,%d), want (2,1)", m.Epoch, m.Seq)
	}
	if got := count(r.g.m.applied); got != 2 {
		t.Fatalf("applied = %d, want 2", got)
	}
	if got := rejected(r.g, "stale"); got != 3 {
		t.Fatalf("stale = %d, want 3", got)
	}
}

func TestStreamDedup(t *testing.T) {
	_, js := setup(t)
	r := start(t, js, newIndex(t), Defaults("t"))
	b := encode(t, "a", 41, 29, 1, 1)
	if ack := send(t, js, b, jetstream.WithMsgID("a:1:1")); ack.Duplicate {
		t.Fatal("first publish marked duplicate")
	}
	if ack := send(t, js, b, jetstream.WithMsgID("a:1:1")); !ack.Duplicate {
		t.Fatal("second publish with the same Msg-Id was stored")
	}
	send(t, js, b)
	drained(t, r.g.cons)
	if got := count(r.g.m.received); got != 2 {
		t.Fatalf("received = %d, want 2: one dropped by the stream, one stale", got)
	}
	if got := rejected(r.g, "stale"); got != 1 {
		t.Fatalf("stale = %d, want 1", got)
	}
}

func TestInvalid(t *testing.T) {
	_, js := setup(t)
	r := start(t, js, newIndex(t), Defaults("t"))
	bad := map[string][]byte{
		"decode": []byte{0xff, 0xff, 0xff},
		"id":     encode(t, "", 41, 29, 1, 1),
		"coords": encode(t, "b", 91, 29, 1, 1),
		"key":    encode(t, "c", 41, 29, 0, 1),
	}
	nan := encode(t, "d", math.NaN(), 29, 1, 1)
	pos(t, js, "ok1", 41, 1, 1)
	for _, b := range bad {
		send(t, js, b)
	}
	send(t, js, nan)
	send(t, js, encode(t, "e", 41, 181, 1, 1))
	pos(t, js, "ok2", 41.001, 1, 1)
	drained(t, r.g.cons)

	if n := r.idx.Len(); n != 2 {
		t.Fatalf("Len = %d, want 2", n)
	}
	for reason, want := range map[string]int{"decode": 1, "id": 1, "coords": 3, "key": 1} {
		if got := rejected(r.g, reason); got != want {
			t.Errorf("rejected[%s] = %d, want %d", reason, got, want)
		}
	}
	if got := count(r.g.m.dead); got != 6 {
		t.Fatalf("dead = %d, want 6", got)
	}
	if got := count(r.g.m.retried); got != 0 {
		t.Fatalf("retried = %d, want 0", got)
	}

	dlq, err := js.Stream(context.Background(), bus.DeadStream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := dlq.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 6 {
		t.Fatalf("dead-letter stream has %d messages, want 6", info.State.Msgs)
	}
	m, err := dlq.GetMsg(context.Background(), info.State.FirstSeq)
	if err != nil {
		t.Fatal(err)
	}
	if m.Header.Get("Geofleet-Reason") == "" || m.Header.Get("Geofleet-Stream-Seq") == "" || m.Header.Get("Geofleet-Subject") != subj {
		t.Fatalf("dead letter headers %v", m.Header)
	}
}

func TestRedelivery(t *testing.T) {
	_, js := setup(t)
	cfg := Defaults("t")
	cfg.AckWait = 500 * time.Millisecond
	if _, err := New(context.Background(), js, newIndex(t), cfg, prometheus.NewRegistry(), slog.Default()); err != nil {
		t.Fatal(err)
	}
	for v := range 10 {
		pos(t, js, fmt.Sprintf("v%d", v), 41, 1, 1)
	}
	c, err := js.Consumer(context.Background(), bus.Stream, "t")
	if err != nil {
		t.Fatal(err)
	}
	batch, err := c.Fetch(10, jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for range batch.Messages() {
		got++
	}
	if got != 10 {
		t.Fatalf("fetched %d, want 10", got)
	}

	r := start(t, js, newIndex(t), cfg)
	drained(t, r.g.cons)
	if n := r.idx.Len(); n != 10 {
		t.Fatalf("Len = %d, want 10", n)
	}
	if got := count(r.g.m.retried); got != 10 {
		t.Fatalf("retried = %d, want 10", got)
	}
}

func TestReprocessing(t *testing.T) {
	_, js := setup(t)
	idx := newIndex(t)
	a := start(t, js, idx, Defaults("a"))
	b := start(t, js, idx, Defaults("b"))
	for seq := uint64(1); seq <= 20; seq++ {
		for v := range 5 {
			pos(t, js, fmt.Sprintf("v%d", v), 41+float64(seq)*0.001, 1, seq)
		}
	}
	drained(t, a.g.cons)
	drained(t, b.g.cons)
	if n := idx.Len(); n != 5 {
		t.Fatalf("Len = %d, want 5", n)
	}
	for v := range 5 {
		m := latest(t, idx, fmt.Sprintf("v%d", v), 41.02)
		if m.Seq != 20 {
			t.Fatalf("v%d seq %d, want 20", v, m.Seq)
		}
	}
	applied := count(a.g.m.applied) + count(b.g.m.applied)
	stale := rejected(a.g, "stale") + rejected(b.g, "stale")
	if applied+stale != 200 || applied < 100 {
		t.Fatalf("applied %d + stale %d, want 200 with at least 100 applied", applied, stale)
	}
}

func TestConsumerRestart(t *testing.T) {
	_, js := setup(t)
	idx := newIndex(t)
	a := start(t, js, idx, Defaults("t"))
	for v := range 50 {
		pos(t, js, fmt.Sprintf("v%d", v), 41, 1, 1)
	}
	drained(t, a.g.cons)
	a.stop()

	for v := range 50 {
		pos(t, js, fmt.Sprintf("v%d", v), 41.001, 1, 2)
	}
	b := start(t, js, idx, Defaults("t"))
	drained(t, b.g.cons)
	if got := count(b.g.m.applied); got != 50 {
		t.Fatalf("applied after restart = %d, want 50", got)
	}
	for v := range 50 {
		if m := latest(t, idx, fmt.Sprintf("v%d", v), 41.001); m.Seq != 2 {
			t.Fatalf("v%d seq %d, want 2", v, m.Seq)
		}
	}
}

func TestReconnect(t *testing.T) {
	s, js := setup(t)
	r := start(t, js, newIndex(t), Defaults("t"))
	for v := range 20 {
		pos(t, js, fmt.Sprintf("v%d", v), 41, 1, 1)
	}
	drained(t, r.g.cons)

	s.Down()
	time.Sleep(200 * time.Millisecond)
	s.Up()

	jstest.Wait(t, "publish after restart", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := js.Publish(ctx, subj, encode(t, "v0", 41.001, 29, 1, 2))
		return err == nil
	})
	for v := 1; v < 20; v++ {
		pos(t, js, fmt.Sprintf("v%d", v), 41.001, 1, 2)
	}
	drained(t, r.g.cons)
	for v := range 20 {
		if m := latest(t, r.idx, fmt.Sprintf("v%d", v), 41.001); m.Seq != 2 {
			t.Fatalf("v%d seq %d, want 2", v, m.Seq)
		}
	}
}
