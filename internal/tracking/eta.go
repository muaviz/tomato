package tracking

import (
	"math"

	"github.com/muaviz/tomato/internal/orders"
)

const defaultSpeedKMH = 24.0

// ComputeETA returns (etaMinutes, distanceKM) for the given order state.
// etaMinutes is nil for PLACED, ACCEPTED, unassigned READY, and CANCELLED; 0 for DELIVERED.
func ComputeETA(status string, hasRider bool, pickup, dropoff orders.Point, riderPos *orders.RiderLocationDTO, speedKMH float64) (*int, *float64) {
	if speedKMH <= 0 {
		speedKMH = defaultSpeedKMH
	}
	speedKMPerMin := speedKMH / 60.0

	switch status {
	case orders.StatusDelivered:
		zero := 0
		zd := 0.0
		return &zero, &zd
	case orders.StatusCancelled, orders.StatusPlaced, orders.StatusAccepted:
		return nil, nil
	case orders.StatusReady:
		if !hasRider {
			return nil, nil
		}
		if riderPos != nil {
			dist := orders.HaversineKM(riderPos.Lat, riderPos.Lng, pickup.Lat, pickup.Lng) +
				orders.HaversineKM(pickup.Lat, pickup.Lng, dropoff.Lat, dropoff.Lng)
			mins := int(math.Max(1, math.Ceil(dist/speedKMPerMin+3)))
			rounded := math.Round(dist*100) / 100
			return &mins, &rounded
		}
		dist := orders.HaversineKM(pickup.Lat, pickup.Lng, dropoff.Lat, dropoff.Lng)
		mins := int(math.Max(1, math.Ceil(dist/speedKMPerMin+5)))
		rounded := math.Round(dist*100) / 100
		return &mins, &rounded
	case orders.StatusPickedUp:
		var dist float64
		if riderPos != nil {
			dist = orders.HaversineKM(riderPos.Lat, riderPos.Lng, dropoff.Lat, dropoff.Lng)
		} else {
			dist = orders.HaversineKM(pickup.Lat, pickup.Lng, dropoff.Lat, dropoff.Lng)
		}
		mins := int(math.Max(1, math.Ceil(dist/speedKMPerMin)))
		rounded := math.Round(dist*100) / 100
		return &mins, &rounded
	default:
		return nil, nil
	}
}
