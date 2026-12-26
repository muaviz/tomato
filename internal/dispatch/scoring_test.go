package dispatch

import (
	"testing"

	"github.com/muaviz/tomato/internal/orders"
)

func TestComputeSurge(t *testing.T) {
	s0 := ComputeSurge(0, 10)
	if s0.SurgeRatio != 0 || s0.SurgeMultiplier != 1.0 {
		t.Fatalf("expected 0/1.0, got %+v", s0)
	}
	s1 := ComputeSurge(20, 10)
	if s1.SurgeRatio != 2.0 || s1.SurgeMultiplier != 1.5 {
		t.Fatalf("expected 2.0/1.5, got %+v", s1)
	}
	// Clamped to 2.5 max and zero riders defaults denominator to 1.
	s2 := ComputeSurge(10, 0)
	if s2.SurgeMultiplier != 2.5 {
		t.Fatalf("expected clamped 2.5, got %+v", s2)
	}
}

func TestBatchDetourKM(t *testing.T) {
	p1 := orders.Point{Lat: 12.9716, Lng: 77.5946}
	d1 := orders.Point{Lat: 12.9900, Lng: 77.6100}
	nearPickup := orders.Point{Lat: 12.9730, Lng: 77.5960}
	nearDrop := orders.Point{Lat: 12.9920, Lng: 77.6120}
	farPickup := orders.Point{Lat: 13.0200, Lng: 77.6400}
	farDrop := orders.Point{Lat: 12.9000, Lng: 77.5000}

	// READY order: anchor is existing_pickup (p1).
	readyOrd := activeOrderInfo{Status: orders.StatusReady, Pickup: p1, Dropoff: d1}
	if _, ok := BatchDetourKM(readyOrd, nil, nearPickup, nearDrop); !ok {
		t.Fatal("expected near READY batch to be eligible")
	}
	if _, ok := BatchDetourKM(readyOrd, nil, farPickup, nearDrop); ok {
		t.Fatal("expected far pickup batch to be rejected")
	}
	if _, ok := BatchDetourKM(readyOrd, nil, nearPickup, farDrop); ok {
		t.Fatal("expected large detour batch to be rejected")
	}

	// PICKED_UP order: anchor is rider's live position, not original pickup.
	pickedOrd := activeOrderInfo{Status: orders.StatusPickedUp, Pickup: p1, Dropoff: d1}
	if _, ok := BatchDetourKM(pickedOrd, nil, nearPickup, nearDrop); ok {
		t.Fatal("expected PICKED_UP batch without riderPos to be rejected")
	}
	riderNearP2 := &orders.RiderLocationDTO{Lat: 12.9732, Lng: 77.5962}
	if _, ok := BatchDetourKM(pickedOrd, riderNearP2, nearPickup, nearDrop); !ok {
		t.Fatal("expected PICKED_UP batch near riderPos to be eligible")
	}
	riderFarFromP2 := &orders.RiderLocationDTO{Lat: 12.9890, Lng: 77.6090}
	if _, ok := BatchDetourKM(pickedOrd, riderFarFromP2, p1, nearDrop); ok {
		t.Fatal("expected PICKED_UP batch yanking rider backwards to p1 to be rejected")
	}
}
