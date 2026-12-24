package tracking

import (
	"testing"

	"github.com/muaviz/tomato/internal/orders"
)

func TestComputeETA(t *testing.T) {
	pickup := orders.Point{Lat: 12.9716, Lng: 77.5946}
	dropoff := orders.Point{Lat: 12.9816, Lng: 77.6046}
	riderPos := &orders.RiderLocationDTO{Lat: 12.9616, Lng: 77.5846}

	if eta, _ := ComputeETA(orders.StatusPlaced, false, pickup, dropoff, nil, 24); eta != nil {
		t.Fatalf("PLACED should have nil ETA, got %d", *eta)
	}
	if eta, _ := ComputeETA(orders.StatusReady, false, pickup, dropoff, nil, 24); eta != nil {
		t.Fatalf("unassigned READY should have nil ETA, got %d", *eta)
	}
	if eta, dist := ComputeETA(orders.StatusReady, true, pickup, dropoff, riderPos, 24); eta == nil || *eta <= 3 || dist == nil || *dist <= 0 {
		t.Fatalf("assigned READY with pos invalid: eta=%v dist=%v", eta, dist)
	}
	if eta, _ := ComputeETA(orders.StatusReady, true, pickup, dropoff, nil, 24); eta == nil || *eta < 5 {
		t.Fatalf("assigned READY without pos invalid: eta=%v", eta)
	}
	etaWithPos, distWithPos := ComputeETA(orders.StatusPickedUp, true, pickup, dropoff, riderPos, 24)
	if etaWithPos == nil || *etaWithPos < 1 || distWithPos == nil || *distWithPos <= 0 {
		t.Fatalf("PICKED_UP with pos invalid: eta=%v dist=%v", etaWithPos, distWithPos)
	}
	if eta, _ := ComputeETA(orders.StatusDelivered, true, pickup, dropoff, riderPos, 24); eta == nil || *eta != 0 {
		t.Fatalf("DELIVERED should have ETA 0, got %v", eta)
	}
	if eta, _ := ComputeETA(orders.StatusCancelled, false, pickup, dropoff, nil, 24); eta != nil {
		t.Fatalf("CANCELLED should have nil ETA, got %d", *eta)
	}
}
