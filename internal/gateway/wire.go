package gateway

import (
	"encoding/json"
	"strconv"

	"geofleet/internal/geo"
)

const (
	Version     = 1
	Subprotocol = "geofleet.v1"
	readLimit   = 4 << 10
	frameLimit  = 72 << 10
	frameMax    = 256
)

type request struct {
	V        int     `json:"v"`
	Type     string  `json:"type"`
	ID       *uint64 `json:"id,omitempty"`
	Viewport *Box    `json:"viewport,omitempty"`
}

type reply struct {
	V        int     `json:"v"`
	Type     string  `json:"type"`
	ID       *uint64 `json:"id,omitempty"`
	Seq      uint64  `json:"seq"`
	Cells    *int    `json:"cells,omitempty"`
	Snapshot *int    `json:"snapshot,omitempty"`
	Dropped  *int    `json:"dropped,omitempty"`
	Code     string  `json:"code,omitempty"`
	Message  string  `json:"message,omitempty"`
}

func quote(dst []byte, s string) []byte {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return append(dst, b...)
}

func posFrag(p geo.Position) []byte {
	b := make([]byte, 0, 96+len(p.ID))
	b = append(b, `{"id":`...)
	b = quote(b, p.ID)
	b = append(b, `,"lat":`...)
	b = strconv.AppendFloat(b, p.Lat, 'f', -1, 64)
	b = append(b, `,"lng":`...)
	b = strconv.AppendFloat(b, p.Lng, 'f', -1, 64)
	b = append(b, `,"epoch":`...)
	b = strconv.AppendUint(b, p.Epoch, 10)
	b = append(b, `,"vseq":`...)
	b = strconv.AppendUint(b, p.Seq, 10)
	b = append(b, `,"t":`...)
	b = strconv.AppendInt(b, p.Time.UnixNano(), 10)
	return append(b, '}')
}

func leftFrag(id string) []byte {
	b := append([]byte(`{"id":`), quote(nil, id)...)
	return append(b, `,"left":true}`...)
}

func frameHead(dst []byte, seq uint64, sent int64, dropped int) []byte {
	dst = append(dst, `{"v":1,"type":"positions","seq":`...)
	dst = strconv.AppendUint(dst, seq, 10)
	dst = append(dst, `,"sent":`...)
	dst = strconv.AppendInt(dst, sent, 10)
	dst = append(dst, `,"dropped":`...)
	dst = strconv.AppendInt(dst, int64(dropped), 10)
	return append(dst, `,"vehicles":[`...)
}

func pack(buf []byte, items []item, seq uint64, sent int64, dropped int) ([]byte, int) {
	buf = frameHead(buf, seq, sent, dropped)
	n := 0
	for n < len(items) && n < frameMax && (n == 0 || len(buf)+len(items[n].frag)+3 <= frameLimit) {
		if n > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, items[n].frag...)
		n++
	}
	return append(buf, "]}"...), n
}
