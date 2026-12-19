package gateway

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

func (g *Gateway) join(c *client, id string) {
	c.members[id] = struct{}{}
	w := g.watch[id]
	if w == nil {
		w = map[*client]struct{}{}
		g.watch[id] = w
	}
	w[c] = struct{}{}
}

func (g *Gateway) leave(c *client, id string) {
	delete(c.members, id)
	if w := g.watch[id]; w != nil {
		delete(w, c)
		if len(w) == 0 {
			delete(g.watch, id)
		}
	}
}
