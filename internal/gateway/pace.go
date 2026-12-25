package gateway

import (
	"sync/atomic"
	"time"
)

const (
	paceEvery   = 100 * time.Millisecond
	paceUp      = 25 * time.Millisecond
	paceDown    = time.Millisecond
	backlogHigh = 1024
	backlogLow  = 256
)

type pacer struct {
	min time.Duration
	max time.Duration
	cur atomic.Int64
}

func newPacer(low, high time.Duration) *pacer {
	p := &pacer{min: low, max: max(low, high)}
	p.cur.Store(int64(low))
	return p
}

func (p *pacer) interval() time.Duration { return time.Duration(p.cur.Load()) }

func (p *pacer) adjust(backlog uint64) {
	d := p.interval()
	switch {
	case backlog >= backlogHigh:
		d = min(max(2*d, paceUp), p.max)
	case backlog < backlogLow:
		d = max(d-paceDown, p.min)
	}
	p.cur.Store(int64(d))
}

func (g *Gateway) backlog() uint64 { return uint64(len(g.in)) + g.pending }
