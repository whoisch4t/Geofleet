package gateway

import (
	"fmt"
	"testing"
	"time"

	"geofleet/internal/jstest"
)

func TestPacerOpensAndCloses(t *testing.T) {
	p := newPacer(0, 200*time.Millisecond)
	if p.interval() != 0 {
		t.Fatalf("starts at %v, want 0", p.interval())
	}
	p.adjust(backlogHigh - 1)
	if p.interval() != 0 {
		t.Fatalf("a backlog below the limit opened the interval to %v", p.interval())
	}
	for _, want := range []time.Duration{25, 50, 100, 200, 200} {
		p.adjust(backlogHigh)
		if p.interval() != want*time.Millisecond {
			t.Fatalf("interval %v, want %v", p.interval(), want*time.Millisecond)
		}
	}
	p.adjust(backlogLow)
	if p.interval() != 200*time.Millisecond {
		t.Fatalf("a backlog between the limits moved the interval to %v", p.interval())
	}
	prev := p.interval()
	for range 1000 {
		p.adjust(0)
		if d := prev - p.interval(); d < 0 || d > paceDown {
			t.Fatalf("interval went from %v to %v in one step", prev, p.interval())
		}
		prev = p.interval()
	}
	if prev != 0 {
		t.Fatalf("interval %v after recovery, want 0", prev)
	}
}

func TestPacerBounds(t *testing.T) {
	for _, c := range []struct{ min, max, low, high time.Duration }{
		{0, 0, 0, 0},
		{0, 10 * time.Millisecond, 0, 10 * time.Millisecond},
		{40 * time.Millisecond, 100 * time.Millisecond, 40 * time.Millisecond, 100 * time.Millisecond},
		{300 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond},
	} {
		p := newPacer(c.min, c.max)
		for range 20 {
			p.adjust(1 << 20)
		}
		if p.interval() != c.high {
			t.Errorf("min %v max %v: overloaded interval %v, want %v", c.min, c.max, p.interval(), c.high)
		}
		for range 1000 {
			p.adjust(0)
		}
		if p.interval() != c.low {
			t.Errorf("min %v max %v: idle interval %v, want %v", c.min, c.max, p.interval(), c.low)
		}
	}
}

func TestBacklogOpensWriteInterval(t *testing.T) {
	cfg := testConfig()
	cfg.FlushMax = 40 * time.Millisecond
	r := start(t, cfg)
	c := connect(t, r.url)
	c.subscribe(1, boxA)
	gate := make(chan struct{})
	r.g.do(func() { <-gate })
	const n = 3 * backlogHigh
	for i := range n {
		r.burst(fmt.Sprintf("v%d", i%50), 41.005, 29.005, 1, uint64(i/50+1))
	}
	r.flush()
	jstest.Wait(t, "a backlog", func() bool { return len(r.g.in) >= backlogHigh })
	peak := make(chan time.Duration, 1)
	r.g.do(func() {
		r.g.pace.adjust(r.g.backlog())
		peak <- r.g.pace.interval()
	})
	close(gate)
	if d := <-peak; d == 0 {
		t.Error("write interval stayed 0 with a backlog")
	}
	jstest.Wait(t, "interval back to 0", func() bool { return r.g.pace.interval() == 0 })
	jstest.Wait(t, "every vehicle", func() bool { c.drain(20 * time.Millisecond); return len(c.ids()) == 50 })
	r.consistent()
}

func TestFullFrameDoesNotWait(t *testing.T) {
	cfg := testConfig()
	cfg.Flush = 30 * time.Second
	r := start(t, cfg)
	c := connect(t, r.url)
	c.subscribe(1, boxA)
	const n = 2 * frameMax
	for i := range n {
		r.burst(fmt.Sprintf("v%d", i), 41.005, 29.005, 1, 1)
	}
	r.flush()
	jstest.Wait(t, "a full frame before the write interval ends", func() bool {
		c.drain(20 * time.Millisecond)
		return len(c.ids()) >= frameMax
	})
}

func TestMemberBudget(t *testing.T) {
	cfg := testConfig()
	cfg.MaxMembers = 30
	r := start(t, cfg)
	a, b := connect(t, r.url), connect(t, r.url)
	a.subscribe(1, boxA)
	b.subscribe(1, boxB)
	for i := range 40 {
		r.pub(fmt.Sprintf("a%d", i), 41.005, 29.005, 1, 1)
	}
	r.settle()
	a.drain(200 * time.Millisecond)
	if len(a.ids()) != 30 {
		t.Fatalf("client has %d vehicles, want the budget of 30", len(a.ids()))
	}
	if n := r.count("geofleet_ws_messages_dropped_total"); n != 10 {
		t.Fatalf("%v positions dropped, want 10", n)
	}
	r.pub("b0", 41.055, 29.055, 1, 1)
	r.settle()
	b.drain(200 * time.Millisecond)
	if len(b.ids()) != 0 {
		t.Fatal("a position was delivered over the budget")
	}
	a.subscribe(2, boxB)
	r.pub("b0", 41.055, 29.055, 1, 2)
	r.settle()
	b.drain(200 * time.Millisecond)
	if len(b.ids()) != 1 {
		t.Fatal("no delivery after the budget was freed")
	}
	r.consistent()
}
