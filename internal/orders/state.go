package orders

import (
	"math"
	"time"

	"github.com/muaviz/tomato/internal/auth"
)

const (
	StatusPlaced    = "PLACED"
	StatusAccepted  = "ACCEPTED"
	StatusReady     = "READY"
	StatusPickedUp  = "PICKED_UP"
	StatusDelivered = "DELIVERED"
	StatusCancelled = "CANCELLED"
)

const (
	DelayOnTime          = "ON_TIME"
	DelayWaitingPayment  = "WAITING_FOR_PAYMENT"
	DelayRestaurantPrep  = "RESTAURANT_PREP_DELAY"
	DelayNoRider         = "NO_RIDER_AVAILABLE"
	DelayWaitingRider    = "WAITING_FOR_RIDER"
	DelayRiderPickup     = "RIDER_PICKUP_DELAY"
	DelayTransit         = "TRANSIT_DELAY"
	DelayDeliveredLate   = "DELIVERED_LATE"
	DelayCancelled       = "CANCELLED"
	DelayUnknown         = "UNKNOWN"
)

// IsValidManualTransition reports whether (from -> to) is permitted on POST /api/orders/{id}/status.
// PLACED -> ACCEPTED is intentionally excluded (payment webhook only), as are all self-transitions.
func IsValidManualTransition(from, to string) bool {
	switch from {
	case StatusPlaced:
		return to == StatusCancelled
	case StatusAccepted:
		return to == StatusReady || to == StatusCancelled
	case StatusReady:
		return to == StatusPickedUp || to == StatusCancelled
	case StatusPickedUp:
		return to == StatusDelivered
	default:
		return false
	}
}

func RoleAllowedForTransition(from, to, role string) bool {
	if role == auth.RoleAdmin {
		return true
	}
	switch {
	case from == StatusAccepted && to == StatusReady:
		return role == auth.RoleRestaurant
	case from == StatusReady && to == StatusPickedUp:
		return role == auth.RoleRider
	case from == StatusPickedUp && to == StatusDelivered:
		return role == auth.RoleRider
	case from == StatusPlaced && to == StatusCancelled:
		return role == auth.RoleCustomer || role == auth.RoleRestaurant
	case from == StatusAccepted && to == StatusCancelled:
		return role == auth.RoleCustomer || role == auth.RoleRestaurant
	case from == StatusReady && to == StatusCancelled:
		return role == auth.RoleRestaurant
	default:
		return false
	}
}

type DelayInput struct {
	Status          string
	HasRider        bool
	PlacedAt        time.Time
	AcceptedAt      *time.Time
	ReadyAt         *time.Time
	AssignedAt      *time.Time
	PickedUpAt      *time.Time
	DeliveredAt     *time.Time
	ExpiredOffers   int
	PickupLat       float64
	PickupLng       float64
	DropoffLat      float64
	DropoffLng      float64
	AvgSpeedKMH     float64
	Now             time.Time
}

func ClassifyDelay(in DelayInput) string {
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	switch in.Status {
	case StatusCancelled:
		return DelayCancelled
	case StatusDelivered:
		if in.DeliveredAt != nil && in.DeliveredAt.Sub(in.PlacedAt) > 45*time.Minute {
			return DelayDeliveredLate
		}
		return DelayOnTime
	case StatusPlaced:
		if now.Sub(in.PlacedAt) > 5*time.Minute {
			return DelayWaitingPayment
		}
		return DelayOnTime
	case StatusAccepted:
		if in.AcceptedAt != nil && now.Sub(*in.AcceptedAt) > 20*time.Minute {
			return DelayRestaurantPrep
		}
		return DelayOnTime
	case StatusReady:
		if !in.HasRider {
			if in.ExpiredOffers >= 2 || (in.ReadyAt != nil && now.Sub(*in.ReadyAt) > 3*time.Minute) {
				return DelayNoRider
			}
			if in.ReadyAt != nil && now.Sub(*in.ReadyAt) > 1*time.Minute {
				return DelayWaitingRider
			}
			return DelayOnTime
		}
		if in.AssignedAt != nil && now.Sub(*in.AssignedAt) > 10*time.Minute {
			return DelayRiderPickup
		}
		return DelayOnTime
	case StatusPickedUp:
		if in.PickedUpAt == nil {
			return DelayUnknown
		}
		speedKMPerMin := in.AvgSpeedKMH / 60.0
		if speedKMPerMin <= 0 {
			speedKMPerMin = 0.4
		}
		dist := HaversineKM(in.PickupLat, in.PickupLng, in.DropoffLat, in.DropoffLng)
		estMin := math.Ceil(dist / speedKMPerMin)
		threshold := time.Duration(math.Max(15, estMin*1.5) * float64(time.Minute))
		if now.Sub(*in.PickedUpAt) > threshold {
			return DelayTransit
		}
		return DelayOnTime
	default:
		return DelayUnknown
	}
}

func HaversineKM(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusKM = 6371.0
	dLat := (lat2 - lat1) * math.Pi / 180.0
	dLng := (lng2 - lng1) * math.Pi / 180.0
	rLat1 := lat1 * math.Pi / 180.0
	rLat2 := lat2 * math.Pi / 180.0
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(rLat1)*math.Cos(rLat2)*math.Sin(dLng/2)*math.Sin(dLng/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusKM * c
}
