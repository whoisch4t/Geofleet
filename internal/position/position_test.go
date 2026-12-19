package position

import (
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"geofleet/internal/pb"
)

func TestDecode(t *testing.T) {
	enc := func(p *pb.Position) []byte {
		b, err := proto.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	ok := &pb.Position{VehicleId: "a", Lat: 41, Lng: 29, Epoch: 2, Seq: 3, TimeUnixNano: 1e18}
	cases := []struct {
		name string
		b    []byte
		want string
	}{
		{"valid", enc(ok), ""},
		{"garbage", []byte{0xff, 0xff}, "decode"},
		{"empty id", enc(&pb.Position{Lat: 41, Lng: 29, Epoch: 1, Seq: 1}), "id"},
		{"long id", enc(&pb.Position{VehicleId: strings.Repeat("x", MaxID+1), Lat: 41, Lng: 29, Epoch: 1, Seq: 1}), "id"},
		{"max id", enc(&pb.Position{VehicleId: strings.Repeat("x", MaxID), Lat: 41, Lng: 29, Epoch: 1, Seq: 1}), ""},
		{"lat", enc(&pb.Position{VehicleId: "a", Lat: 90.0001, Lng: 29, Epoch: 1, Seq: 1}), "coords"},
		{"lng", enc(&pb.Position{VehicleId: "a", Lat: 41, Lng: -180.5, Epoch: 1, Seq: 1}), "coords"},
		{"nan", enc(&pb.Position{VehicleId: "a", Lat: math.NaN(), Lng: 29, Epoch: 1, Seq: 1}), "coords"},
		{"inf", enc(&pb.Position{VehicleId: "a", Lat: 41, Lng: math.Inf(1), Epoch: 1, Seq: 1}), "coords"},
		{"epoch 0", enc(&pb.Position{VehicleId: "a", Lat: 41, Lng: 29, Seq: 1}), "key"},
		{"seq 0", enc(&pb.Position{VehicleId: "a", Lat: 41, Lng: 29, Epoch: 1}), "key"},
	}
	var msg pb.Position
	for _, c := range cases {
		if _, got := Decode(c.b, &msg); got != c.want {
			t.Errorf("%s: reason %q, want %q", c.name, got, c.want)
		}
	}
	p, _ := Decode(enc(ok), &msg)
	if p.ID != "a" || p.Lat != 41 || p.Lng != 29 || p.Epoch != 2 || p.Seq != 3 || !p.Time.Equal(time.Unix(0, 1e18)) {
		t.Fatalf("decoded %+v", p)
	}
}
