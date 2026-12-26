package orders

import (
	"math"
	"testing"
	"time"
)

func TestStateMachineMatrix(t *testing.T) {
	if IsValidManualTransition(StatusPlaced, StatusAccepted) {
		t.Fatal("PLACED -> ACCEPTED must not be allowed manually")
	}
	if IsValidManualTransition(StatusReady, StatusReady) {
		t.Fatal("self-transition READY -> READY must be rejected")
	}
	if !IsValidManualTransition(StatusAccepted, StatusReady) {
		t.Fatal("ACCEPTED -> READY must be allowed")
	}
	if !IsValidManualTransition(StatusReady, StatusPickedUp) {
		t.Fatal("READY -> PICKED_UP must be allowed")
	}
	if !IsValidManualTransition(StatusPickedUp, StatusDelivered) {
		t.Fatal("PICKED_UP -> DELIVERED must be allowed")
	}
	if !IsValidManualTransition(StatusPlaced, StatusCancelled) || !IsValidManualTransition(StatusAccepted, StatusCancelled) || !IsValidManualTransition(StatusReady, StatusCancelled) {
		t.Fatal("cancellation from PLACED/ACCEPTED/READY must be allowed")
	}
	if IsValidManualTransition(StatusPickedUp, StatusCancelled) || IsValidManualTransition(StatusDelivered, StatusCancelled) {
		t.Fatal("cancellation after pickup must be rejected")
	}
	if RoleAllowedForTransition(StatusReady, StatusCancelled, "customer") {
		t.Fatal("customer must not cancel READY order")
	}
	if !RoleAllowedForTransition(StatusAccepted, StatusCancelled, "customer") {
		t.Fatal("customer must be allowed to cancel ACCEPTED order")
	}
}

func TestClassifyDelay(t *testing.T) {
	now := time.Now().UTC()
	ago := func(d time.Duration) *time.Time { v := now.Add(-d); return &v }

	cases := []struct {
		name string
		in   DelayInput
		want string
	}{
		{"cancelled", DelayInput{Status: StatusCancelled, Now: now}, DelayCancelled},
		{"delivered on time", DelayInput{Status: StatusDelivered, PlacedAt: now.Add(-20 * time.Minute), DeliveredAt: &now, Now: now}, DelayOnTime},
		{"delivered late", DelayInput{Status: StatusDelivered, PlacedAt: now.Add(-50 * time.Minute), DeliveredAt: &now, Now: now}, DelayDeliveredLate},
		{"waiting payment", DelayInput{Status: StatusPlaced, PlacedAt: now.Add(-6 * time.Minute), Now: now}, DelayWaitingPayment},
		{"prep delay", DelayInput{Status: StatusAccepted, AcceptedAt: ago(25 * time.Minute), Now: now}, DelayRestaurantPrep},
		{"waiting rider", DelayInput{Status: StatusReady, HasRider: false, ReadyAt: ago(90 * time.Second), Now: now}, DelayWaitingRider},
		{"no rider by expiry", DelayInput{Status: StatusReady, HasRider: false, ExpiredOffers: 2, ReadyAt: ago(30 * time.Second), Now: now}, DelayNoRider},
		{"pickup delay", DelayInput{Status: StatusReady, HasRider: true, AssignedAt: ago(12 * time.Minute), Now: now}, DelayRiderPickup},
		{"transit delay", DelayInput{Status: StatusPickedUp, HasRider: true, PickedUpAt: ago(20 * time.Minute), PickupLat: 12.97, PickupLng: 77.59, DropoffLat: 12.98, DropoffLng: 77.60, AvgSpeedKMH: 24, Now: now}, DelayTransit},
		{"on time", DelayInput{Status: StatusReady, HasRider: false, ReadyAt: ago(10 * time.Second), Now: now}, DelayOnTime},
	}
	for _, tc := range cases {
		if got := ClassifyDelay(tc.in); got != tc.want {
			t.Fatalf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestHaversineAntipodal(t *testing.T) {
	d := HaversineKM(12.97, 77.59, -12.97, -102.41)
	if math.IsNaN(d) || math.IsInf(d, 0) || d <= 0 {
		t.Fatalf("expected finite positive antipodal distance, got %v", d)
	}
}
