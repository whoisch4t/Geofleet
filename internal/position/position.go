package position

import (
	"time"

	"google.golang.org/protobuf/proto"

	"geofleet/internal/geo"
	"geofleet/internal/pb"
)

const MaxID = 128

func Decode(b []byte, msg *pb.Position) (geo.Position, string) {
	if err := proto.Unmarshal(b, msg); err != nil {
		return geo.Position{}, "decode"
	}
	switch {
	case msg.VehicleId == "" || len(msg.VehicleId) > MaxID:
		return geo.Position{}, "id"
	case !geo.Valid(msg.Lat, msg.Lng):
		return geo.Position{}, "coords"
	case msg.Epoch == 0 || msg.Seq == 0:
		return geo.Position{}, "key"
	}
	return geo.Position{
		ID:    msg.VehicleId,
		Lat:   msg.Lat,
		Lng:   msg.Lng,
		Epoch: msg.Epoch,
		Seq:   msg.Seq,
		Time:  time.Unix(0, msg.TimeUnixNano),
	}, ""
}
