package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
)

var ErrNoRoute = errors.New("osrm: no route")

type LatLng struct{ Lat, Lng float64 }

type Route struct {
	Pts []LatLng
	At  []float64
}

func (r Route) Duration() float64 { return r.At[len(r.At)-1] }

func (r Route) Pos(t float64) LatLng {
	if t <= 0 {
		return r.Pts[0]
	}
	i := sort.SearchFloat64s(r.At, t)
	if i >= len(r.At) {
		return r.Pts[len(r.Pts)-1]
	}
	a, b := r.At[i-1], r.At[i]
	f := 0.0
	if b > a {
		f = (t - a) / (b - a)
	}
	p, q := r.Pts[i-1], r.Pts[i]
	return LatLng{p.Lat + f*(q.Lat-p.Lat), p.Lng + f*(q.Lng-p.Lng)}
}

type Router struct {
	Base   string
	Client *http.Client
}

type reply struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Routes  []struct {
		Geometry string `json:"geometry"`
		Legs     []struct {
			Annotation struct {
				Duration []float64 `json:"duration"`
			} `json:"annotation"`
		} `json:"legs"`
	} `json:"routes"`
}

func (r *Router) Route(ctx context.Context, from, to LatLng) (Route, error) {
	url := r.Base + "/route/v1/driving/" + coord(from) + ";" + coord(to) +
		"?overview=full&geometries=polyline6&annotations=duration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Route{}, err
	}
	res, err := r.Client.Do(req)
	if err != nil {
		return Route{}, fmt.Errorf("osrm: %w", err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if err != nil {
		return Route{}, fmt.Errorf("osrm: read: %w", err)
	}
	var rep reply
	if err := json.Unmarshal(body, &rep); err != nil {
		return Route{}, fmt.Errorf("osrm: status %d: %w", res.StatusCode, err)
	}
	switch {
	case rep.Code == "NoRoute" || rep.Code == "NoSegment":
		return Route{}, ErrNoRoute
	case res.StatusCode != http.StatusOK || rep.Code != "Ok":
		return Route{}, fmt.Errorf("osrm: status %d code %q: %s", res.StatusCode, rep.Code, rep.Message)
	case len(rep.Routes) == 0 || len(rep.Routes[0].Legs) != 1:
		return Route{}, fmt.Errorf("osrm: unexpected reply shape")
	}
	pts, err := decode(rep.Routes[0].Geometry, 1e6)
	if err != nil {
		return Route{}, err
	}
	dur := rep.Routes[0].Legs[0].Annotation.Duration
	if len(dur) != len(pts)-1 {
		return Route{}, fmt.Errorf("osrm: %d durations for %d points", len(dur), len(pts))
	}
	at := make([]float64, len(pts))
	for i, d := range dur {
		at[i+1] = at[i] + d
	}
	if at[len(at)-1] < 1 {
		return Route{}, ErrNoRoute
	}
	return Route{Pts: pts, At: at}, nil
}

func coord(p LatLng) string {
	return strconv.FormatFloat(p.Lng, 'f', 6, 64) + "," + strconv.FormatFloat(p.Lat, 'f', 6, 64)
}

func decode(s string, scale float64) ([]LatLng, error) {
	var pts []LatLng
	var lat, lng int64
	for i := 0; i < len(s); {
		var d [2]int64
		for k := range d {
			var v int64
			var shift uint
			for {
				if i >= len(s) {
					return nil, fmt.Errorf("polyline: truncated at %d", i)
				}
				b := int64(s[i]) - 63
				i++
				if b < 0 || shift > 60 {
					return nil, fmt.Errorf("polyline: bad byte at %d", i-1)
				}
				v |= (b & 0x1f) << shift
				shift += 5
				if b < 0x20 {
					break
				}
			}
			if v&1 != 0 {
				v = ^(v >> 1)
			} else {
				v >>= 1
			}
			d[k] = v
		}
		lat += d[0]
		lng += d[1]
		pts = append(pts, LatLng{float64(lat) / scale, float64(lng) / scale})
	}
	if len(pts) < 2 {
		return nil, fmt.Errorf("polyline: %d points", len(pts))
	}
	return pts, nil
}
