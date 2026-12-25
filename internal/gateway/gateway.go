package gateway

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/uber/h3-go/v4"

	"geofleet/internal/bus"
	"geofleet/internal/geo"
	"geofleet/internal/pb"
	"geofleet/internal/position"
)

const ctrlMax = 64

type Config struct {
	Res          int
	MaxCells     int
	Queue        int
	Stall        time.Duration
	WriteTimeout time.Duration
	Idle         time.Duration
	PingEvery    time.Duration
	PingTimeout  time.Duration
	MaxConns     int
	MaxPerUser   int
	ConsumerIdle time.Duration
	Flush        time.Duration
	FlushMax     time.Duration
	MaxMembers   int
	Tokens       map[string]string
	Origins      []string
}

func Defaults() Config {
	return Config{
		Res:          7,
		MaxCells:     2000,
		Queue:        4096,
		Stall:        5 * time.Second,
		WriteTimeout: 5 * time.Second,
		Idle:         60 * time.Second,
		PingEvery:    15 * time.Second,
		PingTimeout:  10 * time.Second,
		MaxConns:     20000,
		MaxPerUser:   20000,
		ConsumerIdle: 10 * time.Second,
		FlushMax:     150 * time.Millisecond,
		MaxMembers:   8_000_000,
	}
}

func ParseTokens(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		name, token, ok := strings.Cut(pair, ":")
		if !ok || name == "" || len(token) < 16 || strings.ContainsAny(token, " ,;\"") {
			return nil, fmt.Errorf("token entry for %q: want name:token with a token of at least 16 characters", name)
		}
		if _, dup := out[token]; dup {
			return nil, fmt.Errorf("token of %q is used twice", name)
		}
		out[token] = name
	}
	if len(out) == 0 {
		return nil, errors.New("no tokens configured")
	}
	return out, nil
}

type Gateway struct {
	cfg     Config
	nc      *nats.Conn
	js      jetstream.JetStream
	idx     *geo.Index
	m       *metrics
	log     *slog.Logger
	in      chan jetstream.Msg
	ops     chan func()
	done    chan struct{}
	subs    map[h3.Cell]*group
	watch   map[string]*track
	serial  uint64
	members int
	clients map[*client]struct{}
	msg     pb.Position
	pace    *pacer
	pending uint64
	mu      sync.Mutex
	total   int
	perUser map[string]int
	closing bool
	conns   sync.WaitGroup
}

func New(nc *nats.Conn, cfg Config, r prometheus.Registerer, log *slog.Logger) (*Gateway, error) {
	if cfg.Queue < 1 || cfg.MaxCells < 1 || cfg.MaxConns < 1 || cfg.MaxPerUser < 1 || cfg.MaxMembers < 1 || cfg.Flush < 0 || cfg.FlushMax < 0 || len(cfg.Tokens) == 0 {
		return nil, fmt.Errorf("gateway: invalid config")
	}
	idx, err := geo.New(cfg.Res)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	g := &Gateway{
		cfg:     cfg,
		nc:      nc,
		js:      js,
		idx:     idx,
		m:       newMetrics(r),
		log:     log,
		in:      make(chan jetstream.Msg, 8192),
		ops:     make(chan func(), 1024),
		done:    make(chan struct{}),
		subs:    map[h3.Cell]*group{},
		watch:   map[string]*track{},
		clients: map[*client]struct{}{},
		perUser: map[string]int{},
		pace:    newPacer(cfg.Flush, cfg.FlushMax),
	}
	g.m.interval.Set(g.pace.interval().Seconds())
	nc.SetReconnectHandler(func(c *nats.Conn) {
		g.m.reconnects.Inc()
		log.Info("nats reconnected", "url", c.ConnectedUrl())
	})
	nc.SetDisconnectErrHandler(func(_ *nats.Conn, err error) { log.Warn("nats disconnected", "err", err) })
	return g, nil
}

func (g *Gateway) Run(ctx context.Context) error {
	defer close(g.done)
	cons, err := g.js.OrderedConsumer(ctx, bus.Stream, jetstream.OrderedConsumerConfig{
		FilterSubjects:    []string{bus.Subjects},
		DeliverPolicy:     jetstream.DeliverNewPolicy,
		InactiveThreshold: g.cfg.ConsumerIdle,
	})
	if err != nil {
		return fmt.Errorf("gateway: ordered consumer: %w", err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		select {
		case g.in <- m:
		case <-ctx.Done():
		}
	})
	if err != nil {
		return fmt.Errorf("gateway: consume: %w", err)
	}
	defer cc.Stop()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	pace := time.NewTicker(paceEvery)
	defer pace.Stop()
	for {
		select {
		case <-ctx.Done():
			g.shutdown()
			return nil
		case m := <-g.in:
			g.position(m)
		case f := <-g.ops:
			f()
		case now := <-tick.C:
			g.sweep(now)
		case <-pace.C:
			g.pace.adjust(g.backlog())
			g.pending = 0
			g.m.interval.Set(g.pace.interval().Seconds())
		}
	}
}

func (g *Gateway) shutdown() {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()
	for c := range g.clients {
		c.close(websocket.StatusGoingAway, "gateway shutting down", "shutdown")
	}
	gone := make(chan struct{})
	go func() {
		g.conns.Wait()
		close(gone)
	}()
	for {
		select {
		case f := <-g.ops:
			f()
		case <-gone:
			return
		}
	}
}

func (g *Gateway) do(f func()) bool {
	select {
	case g.ops <- f:
		return true
	case <-g.done:
		return false
	}
}

func (g *Gateway) cell(lat, lng float64) h3.Cell {
	c, err := h3.LatLngToCell(h3.NewLatLng(lat, lng), g.cfg.Res)
	if err != nil {
		return 0
	}
	return c
}

func (g *Gateway) position(m jetstream.Msg) {
	start := time.Now()
	p, reason := position.Decode(m.Data(), &g.msg)
	if reason != "" {
		g.m.positions.WithLabelValues("invalid").Inc()
		return
	}
	if meta, err := m.Metadata(); err == nil {
		g.pending = meta.NumPending
		g.m.stage.WithLabelValues("publish_to_store").Observe(meta.Timestamp.Sub(p.Time).Seconds())
		g.m.stage.WithLabelValues("store_to_gateway").Observe(start.Sub(meta.Timestamp).Seconds())
	}
	if ok, err := g.idx.Update(p); err != nil || !ok {
		g.m.positions.WithLabelValues("stale").Inc()
		return
	}
	g.m.positions.WithLabelValues("applied").Inc()

	g.serial++
	var here, gone *event
	if t := g.watch[p.ID]; t != nil {
		for i := 0; i < len(t.links); {
			e := t.links[i]
			if !e.c.box.has(p.Lat, p.Lng) {
				if gone == nil {
					gone = &event{frag: leftFrag(p.ID), left: true, recv: start}
				}
				g.put(e, gone, start)
				g.leave(e)
				continue
			}
			if here == nil {
				here = &event{frag: posFrag(p), recv: start}
			}
			e.c.mark = g.serial
			g.put(e, here, start)
			i++
		}
	}
	if s := g.subs[g.cell(p.Lat, p.Lng)]; s != nil {
		for i := range s.boxes {
			if !s.boxes[i].has(p.Lat, p.Lng) || s.cs[i].mark == g.serial {
				continue
			}
			if here == nil {
				here = &event{frag: posFrag(p), recv: start}
			}
			g.enter(s.cs[i], p.ID, here, start)
		}
	}
	g.m.broadcast.Observe(time.Since(start).Seconds())
}

func (g *Gateway) put(e *entry, ev *event, now time.Time) bool {
	switch e.c.q.put(e, ev, now) {
	case coalesced:
		g.m.coalesced.Inc()
	case dropped:
		g.m.dropped.Inc()
		if e.c.q.stalled(now, g.cfg.Stall) {
			g.slow(e.c, "queue full for too long")
		}
		return false
	}
	return true
}

func (g *Gateway) slow(c *client, why string) {
	if c.close(websocket.StatusPolicyViolation, "slow consumer: "+why, "slow") {
		g.m.slow.Inc()
	}
}

func (g *Gateway) sweep(now time.Time) {
	total := 0
	for c := range g.clients {
		if c.q.stalled(now, g.cfg.Stall) {
			g.slow(c, "queue full for too long")
		}
		total += c.q.size()
	}
	g.m.queued.Set(float64(total))
	g.m.cells.Set(float64(len(g.subs)))
	g.m.members.Set(float64(g.members))
}

func (g *Gateway) Closing() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closing
}

func (g *Gateway) add(c *client) {
	g.clients[c] = struct{}{}
	if g.Closing() {
		c.close(websocket.StatusGoingAway, "gateway shutting down", "shutdown")
	}
}

func (g *Gateway) remove(c *client) {
	for _, cell := range c.cells {
		g.unsub(cell, c)
	}
	for len(c.members) > 0 {
		g.leave(c.members[len(c.members)-1])
	}
	c.cells = nil
	delete(g.clients, c)
}

func (g *Gateway) unsub(cell h3.Cell, c *client) {
	if s := g.subs[cell]; s != nil {
		s.del(c)
		if len(s.cs) == 0 {
			delete(g.subs, cell)
		}
	}
}

func (g *Gateway) subscribe(c *client, id *uint64, box Box) {
	cells, err := cover(box, g.cfg.Res, g.cfg.MaxCells)
	if err != nil {
		code := err.Error()
		if !errors.Is(err, errInvalid) && !errors.Is(err, errTooLarge) {
			code = "internal"
			g.log.Error("viewport cover", "err", err)
		}
		g.m.requests.WithLabelValues(code).Inc()
		c.reply(reply{Type: "error", ID: id, Code: code, Message: "subscription unchanged"})
		return
	}
	keep := make(map[h3.Cell]struct{}, len(cells))
	for _, cell := range cells {
		keep[cell] = struct{}{}
	}
	for _, cell := range c.cells {
		if _, ok := keep[cell]; !ok {
			g.unsub(cell, c)
		}
	}
	for _, cell := range cells {
		s := g.subs[cell]
		if s == nil {
			s = &group{at: map[*client]int{}}
			g.subs[cell] = s
		}
		s.set(c, box)
	}
	c.cells, c.box = cells, box

	now := time.Now()
	g.serial++
	for i := 0; i < len(c.members); {
		e := c.members[i]
		if p, ok := g.idx.Get(e.t.id); !ok || !box.has(p.Lat, p.Lng) {
			g.put(e, &event{frag: leftFrag(e.t.id), left: true, recv: now}, now)
			g.leave(e)
			continue
		}
		e.t.mark = g.serial
		i++
	}
	snap, lost := 0, 0
	for _, cell := range cells {
		g.idx.Each(cell, func(p geo.Position) {
			if t := g.watch[p.ID]; !box.has(p.Lat, p.Lng) || t != nil && t.mark == g.serial {
				return
			}
			if g.enter(c, p.ID, &event{frag: posFrag(p), recv: now}, now) {
				snap++
			} else {
				lost++
			}
		})
	}
	n := len(cells)
	g.m.requests.WithLabelValues("subscribed").Inc()
	c.reply(reply{Type: "subscribed", ID: id, Cells: &n, Snapshot: &snap, Dropped: &lost})
}

func (g *Gateway) auth(r *http.Request) (string, bool) {
	for _, h := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, p := range strings.Split(h, ",") {
			token, ok := strings.CutPrefix(strings.TrimSpace(p), "bearer.")
			if !ok {
				continue
			}
			for known, user := range g.cfg.Tokens {
				if subtle.ConstantTimeCompare([]byte(token), []byte(known)) == 1 {
					return user, true
				}
			}
		}
	}
	return "", false
}

func (g *Gateway) admit(user string) (int, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.closing:
		return http.StatusServiceUnavailable, "shutting_down"
	case g.total >= g.cfg.MaxConns:
		return http.StatusServiceUnavailable, "max_conns"
	case g.perUser[user] >= g.cfg.MaxPerUser:
		return http.StatusTooManyRequests, "max_per_user"
	}
	g.total++
	g.perUser[user]++
	g.conns.Add(1)
	return 0, ""
}

func (g *Gateway) release(user string) {
	g.mu.Lock()
	g.total--
	if g.perUser[user]--; g.perUser[user] == 0 {
		delete(g.perUser, user)
	}
	g.mu.Unlock()
	g.conns.Done()
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user, ok := g.auth(r)
	if !ok {
		g.m.refused.WithLabelValues("auth").Inc()
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if code, why := g.admit(user); code != 0 {
		g.m.refused.WithLabelValues(why).Inc()
		http.Error(w, why, code)
		return
	}
	defer g.release(user)
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:   []string{Subprotocol},
		OriginPatterns: g.cfg.Origins,
	})
	if err != nil {
		g.m.refused.WithLabelValues("upgrade").Inc()
		return
	}
	if conn.Subprotocol() != Subprotocol {
		g.m.refused.WithLabelValues("subprotocol").Inc()
		conn.Close(websocket.StatusPolicyViolation, "subprotocol "+Subprotocol+" required")
		return
	}
	conn.SetReadLimit(readLimit)
	ctx, cancel := context.WithCancel(context.Background())
	c := &client{g: g, conn: conn, user: user, q: newQueue(g.cfg.Queue), ctx: ctx, cancel: cancel}
	if !g.do(func() { g.add(c) }) {
		c.close(websocket.StatusGoingAway, "gateway shutting down", "shutdown")
		return
	}
	g.m.conns.Inc()
	g.m.active.Inc()
	defer g.m.active.Dec()

	var wg sync.WaitGroup
	wg.Go(c.writer)
	wg.Go(c.heartbeat)
	reason := c.reader()
	c.close(websocket.StatusNormalClosure, "", reason)
	g.do(func() { g.remove(c) })
	wg.Wait()
}

type client struct {
	g       *Gateway
	conn    *websocket.Conn
	user    string
	q       *queue
	ctx     context.Context
	cancel  context.CancelFunc
	once    sync.Once
	box     Box
	cells   []h3.Cell
	members []*entry
	mark    uint64
}

func (c *client) close(code websocket.StatusCode, why, reason string) bool {
	return c.end(reason, func() { c.conn.Close(code, why) })
}

func (c *client) end(reason string, shut func()) bool {
	first := false
	c.once.Do(func() {
		first = true
		c.g.m.closed.WithLabelValues(reason).Inc()
		go func() {
			shut()
			c.cancel()
		}()
	})
	return first
}

func (c *client) reply(r reply) {
	r.V = Version
	if !c.q.control(r, ctrlMax) {
		c.close(websocket.StatusPolicyViolation, "too many unanswered requests", "control_overflow")
	}
}

func (c *client) reader() string {
	for {
		ctx, cancel := context.WithTimeout(c.ctx, c.g.cfg.Idle)
		typ, b, err := c.conn.Read(ctx)
		expired := ctx.Err() != nil && c.ctx.Err() == nil
		cancel()
		if err != nil {
			switch {
			case expired:
				return "idle"
			case c.ctx.Err() != nil:
				return "closed_by_gateway"
			case websocket.CloseStatus(err) == websocket.StatusMessageTooBig || strings.Contains(err.Error(), "read limited"):
				return "too_big"
			case websocket.CloseStatus(err) != -1:
				return "client_closed"
			}
			return "read_error"
		}
		c.g.m.received.Inc()
		c.handle(typ, b)
	}
}

func (c *client) handle(typ websocket.MessageType, b []byte) {
	var req request
	if typ != websocket.MessageText || json.Unmarshal(b, &req) != nil || req.Type == "" {
		c.g.m.requests.WithLabelValues("bad_message").Inc()
		c.reply(reply{Type: "error", Code: "bad_message", Message: "want a JSON text message with v and type"})
		return
	}
	if req.V != Version {
		c.g.m.requests.WithLabelValues("unsupported_version").Inc()
		c.reply(reply{Type: "error", ID: req.ID, Code: "unsupported_version", Message: "this gateway speaks v1"})
		return
	}
	switch req.Type {
	case "ping":
		c.g.m.requests.WithLabelValues("ping").Inc()
		c.reply(reply{Type: "pong", ID: req.ID})
	case "subscribe":
		if req.Viewport == nil {
			c.g.m.requests.WithLabelValues("bad_message").Inc()
			c.reply(reply{Type: "error", ID: req.ID, Code: "bad_message", Message: "subscribe needs a viewport"})
			return
		}
		box := *req.Viewport
		c.g.do(func() { c.g.subscribe(c, req.ID, box) })
	default:
		c.g.m.requests.WithLabelValues("bad_message").Inc()
		c.reply(reply{Type: "error", ID: req.ID, Code: "bad_message", Message: "unknown type"})
	}
}

func (c *client) heartbeat() {
	t := time.NewTicker(c.g.cfg.PingEvery)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		ctx, cancel := context.WithTimeout(c.ctx, c.g.cfg.PingTimeout)
		err := c.conn.Ping(ctx)
		cancel()
		if err != nil && c.ctx.Err() == nil {
			c.close(websocket.StatusGoingAway, "ping timeout", "ping_timeout")
			return
		}
	}
}

func (c *client) writer() {
	var seq uint64
	var last time.Time
	hold := time.NewTimer(0)
	<-hold.C
	defer hold.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.q.signal:
		}
		if d := c.g.pace.interval() - time.Since(last); d > 0 && !c.q.frameReady() {
			hold.Reset(d)
			select {
			case <-c.ctx.Done():
				return
			case <-hold.C:
			case <-c.q.full:
			}
		}
		last = time.Now()
		if !c.drain(&seq) {
			return
		}
	}
}

type scratch struct {
	items []item
	buf   []byte
}

var scratches = sync.Pool{New: func() any { return &scratch{items: make([]item, 0, frameMax)} }}

func (c *client) drain(seq *uint64) bool {
	for {
		more, ok := c.batch(seq)
		if !ok || !more {
			return ok
		}
	}
}

func (c *client) batch(seq *uint64) (more, ok bool) {
	w := scratches.Get().(*scratch)
	defer func() {
		clear(w.items)
		scratches.Put(w)
	}()
	var ctrl []reply
	var lost int
	ctrl, w.items, lost = c.q.take(w.items[:0], frameMax)
	for _, r := range ctrl {
		*seq++
		r.Seq = *seq
		b, err := json.Marshal(r)
		if err != nil {
			c.g.log.Error("encode reply", "err", err)
			continue
		}
		if !c.write(b) {
			return false, false
		}
	}
	if len(w.items) > 0 {
		c.g.m.queueSize.Observe(float64(len(w.items)))
	}
	for items := w.items; len(items) > 0; {
		*seq++
		now := time.Now()
		var n int
		w.buf, n = pack(w.buf[:0], items, *seq, now.UnixNano(), lost)
		lost = 0
		for _, it := range items[:n] {
			c.g.m.queueStage.Observe(now.Sub(it.recv).Seconds())
		}
		items = items[n:]
		if !c.write(w.buf) {
			return false, false
		}
		c.g.m.delivered.Add(float64(n))
	}
	return len(w.items) == frameMax, true
}

func (c *client) write(b []byte) bool {
	start := time.Now()
	t := time.AfterFunc(c.g.cfg.WriteTimeout, func() {
		if c.end("slow", func() { c.conn.CloseNow() }) {
			c.g.m.slow.Inc()
		}
	})
	err := c.conn.Write(c.ctx, websocket.MessageText, b)
	t.Stop()
	c.g.m.write.Observe(time.Since(start).Seconds())
	if err != nil {
		c.close(websocket.StatusInternalError, "write failed", "write_error")
		return false
	}
	c.g.m.sent.Inc()
	return true
}
