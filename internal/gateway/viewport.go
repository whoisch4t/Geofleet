package gateway

import (
	"errors"
	"fmt"
	"math"

	"github.com/uber/h3-go/v4"
)

const margin = 1e-4

var (
	errInvalid  = errors.New("invalid_viewport")
	errTooLarge = errors.New("viewport_too_large")
)

type Box struct {
	South float64 `json:"south"`
	West  float64 `json:"west"`
	North float64 `json:"north"`
	East  float64 `json:"east"`
}

func (b Box) valid() bool {
	for _, v := range []float64{b.South, b.West, b.North, b.East} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return b.South >= -90 && b.North <= 90 && b.West >= -180 && b.East <= 180 &&
		b.South < b.North && b.West < b.East
}

func (b Box) has(lat, lng float64) bool {
	return lat >= b.South && lat <= b.North && lng >= b.West && lng <= b.East
}

func cover(b Box, res, max int) ([]h3.Cell, error) {
	if !b.valid() {
		return nil, errInvalid
	}
	s, n := math.Max(b.South-margin, -90), math.Min(b.North+margin, 90)
	w, e := math.Max(b.West-margin, -180), math.Min(b.East+margin, 180)
	ring := []h3.LatLng{{Lat: s, Lng: w}, {Lat: s, Lng: e}, {Lat: n, Lng: e}, {Lat: n, Lng: w}}
	cells, err := h3.PolygonToCellsExperimental(h3.GeoPolygon{GeoLoop: ring}, res, h3.ContainmentOverlapping, int64(max))
	if err != nil {
		if errors.Is(err, h3.ErrMemoryBounds) {
			return nil, errTooLarge
		}
		return nil, fmt.Errorf("cover: %w", err)
	}
	if len(cells) > max {
		return nil, errTooLarge
	}
	return cells, nil
}
