package gateway

import "time"

type group struct {
	boxes []Box
	cs    []*client
	at    map[*client]int
}

func (s *group) set(c *client, b Box) {
	if i, ok := s.at[c]; ok {
		s.boxes[i] = b
		return
	}
	s.at[c] = len(s.cs)
	s.cs = append(s.cs, c)
	s.boxes = append(s.boxes, b)
}

func (s *group) del(c *client) {
	i, ok := s.at[c]
	if !ok {
		return
	}
	last := len(s.cs) - 1
	s.cs[i], s.boxes[i] = s.cs[last], s.boxes[last]
	s.at[s.cs[i]] = i
	s.cs[last] = nil
	s.cs, s.boxes = s.cs[:last], s.boxes[:last]
	delete(s.at, c)
}

func (g *Gateway) enter(c *client, id string, ev *event, now time.Time) bool {
	if g.members >= g.cfg.MaxMembers {
		g.m.dropped.Inc()
		c.q.lose()
		return false
	}
	t := g.watch[id]
	if t == nil {
		t = &track{id: id}
	}
	e := c.q.leaving(t)
	if e == nil {
		e = &entry{c: c, t: t}
	}
	if !g.put(e, ev, now) {
		return false
	}
	if len(t.links) == 0 {
		g.watch[id] = t
	}
	e.slot, e.pos = uint32(len(t.links)), uint32(len(c.members))
	t.links = append(t.links, e)
	c.members = append(c.members, e)
	g.members++
	return true
}

func (g *Gateway) leave(e *entry) {
	t, c := e.t, e.c
	last := len(t.links) - 1
	t.links[e.slot] = t.links[last]
	t.links[e.slot].slot = e.slot
	t.links[last] = nil
	t.links = t.links[:last]
	if last == 0 {
		delete(g.watch, t.id)
	}
	last = len(c.members) - 1
	c.members[e.pos] = c.members[last]
	c.members[e.pos].pos = e.pos
	c.members[last] = nil
	c.members = c.members[:last]
	g.members--
}
