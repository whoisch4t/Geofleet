package gateway

import (
	"sync"
	"time"
)

type event struct {
	frag []byte
	left bool
	recv time.Time
}

type item struct {
	id string
	*event
}

type track struct {
	id    string
	links []*entry
	mark  uint64
}

type entry struct {
	c    *client
	t    *track
	ev   *event
	slot uint32
	pos  uint32
}

type queue struct {
	mu        sync.Mutex
	limit     int
	n         int
	order     []*entry
	head      int
	lefts     map[string]*entry
	ctrl      []reply
	dropped   int
	fullSince time.Time
	signal    chan struct{}
	full      chan struct{}
}

func newQueue(limit int) *queue {
	return &queue{limit: limit, lefts: map[string]*entry{}, signal: make(chan struct{}, 1), full: make(chan struct{}, 1)}
}

func (q *queue) wake() {
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

type outcome int

const (
	queued outcome = iota
	coalesced
	dropped
)

func (q *queue) put(e *entry, ev *event, now time.Time) outcome {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e.ev == nil && !ev.left && q.n >= q.limit {
		q.dropped++
		if q.fullSince.IsZero() {
			q.fullSince = now
		}
		return dropped
	}
	was := e.ev
	e.ev = ev
	switch {
	case ev.left:
		q.lefts[e.t.id] = e
	case was != nil && was.left:
		delete(q.lefts, e.t.id)
	}
	if was != nil {
		return coalesced
	}
	q.order = append(q.order, e)
	q.n++
	q.wake()
	if q.n == min(frameMax, q.limit) {
		select {
		case q.full <- struct{}{}:
		default:
		}
	}
	return queued
}

func (q *queue) leaving(t *track) *entry {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.lefts[t.id]
	if e != nil {
		e.t = t
	}
	return e
}

func (q *queue) lose() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropped++
}

func (q *queue) control(r reply, max int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.ctrl) >= max {
		return false
	}
	q.ctrl = append(q.ctrl, r)
	q.wake()
	return true
}

func (q *queue) stalled(now time.Time, after time.Duration) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.fullSince.IsZero() && now.Sub(q.fullSince) > after
}

func (q *queue) size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

func (q *queue) frameReady() bool {
	select {
	case <-q.full:
	default:
	}
	return q.size() >= min(frameMax, q.limit)
}

func (q *queue) take(dst []item, max int) ([]reply, []item, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	ctrl := q.ctrl
	q.ctrl = nil
	for len(dst) < max && q.head < len(q.order) {
		e := q.order[q.head]
		q.order[q.head] = nil
		q.head++
		q.n--
		if e.ev.left {
			delete(q.lefts, e.t.id)
		}
		dst = append(dst, item{id: e.t.id, event: e.ev})
		e.ev = nil
	}
	switch {
	case q.head == len(q.order):
		q.order, q.head = q.order[:0], 0
	case q.head > 1024 && q.head*2 > len(q.order):
		n := copy(q.order, q.order[q.head:])
		clear(q.order[n:])
		q.order, q.head = q.order[:n], 0
	}
	if q.n < q.limit {
		q.fullSince = time.Time{}
	}
	d := 0
	if len(dst) > 0 {
		d, q.dropped = q.dropped, 0
	}
	return ctrl, dst, d
}
