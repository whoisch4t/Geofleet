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
	event
}

type queue struct {
	mu        sync.Mutex
	limit     int
	items     map[string]event
	order     []string
	head      int
	ctrl      []reply
	dropped   int
	fullSince time.Time
	signal    chan struct{}
}

func newQueue(limit int) *queue {
	return &queue{limit: limit, items: map[string]event{}, signal: make(chan struct{}, 1)}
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

func (q *queue) put(id string, ev event, now time.Time) outcome {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.items[id]; ok {
		q.items[id] = ev
		return coalesced
	}
	if !ev.left && len(q.items) >= q.limit {
		q.dropped++
		if q.fullSince.IsZero() {
			q.fullSince = now
		}
		return dropped
	}
	q.items[id] = ev
	q.order = append(q.order, id)
	q.wake()
	return queued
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
	return len(q.items)
}

func (q *queue) take(dst []item, max int) ([]reply, []item, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	ctrl := q.ctrl
	q.ctrl = nil
	for len(dst) < max && q.head < len(q.order) {
		id := q.order[q.head]
		q.order[q.head] = ""
		q.head++
		dst = append(dst, item{id: id, event: q.items[id]})
		delete(q.items, id)
	}
	if q.head > 1024 && q.head*2 > len(q.order) {
		q.order = append(q.order[:0], q.order[q.head:]...)
		q.head = 0
	}
	if len(q.items) < q.limit {
		q.fullSince = time.Time{}
	}
	d := 0
	if len(dst) > 0 {
		d, q.dropped = q.dropped, 0
	}
	return ctrl, dst, d
}
