package dispatch

import (
	"context"
	"math"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/muaviz/tomato/internal/orders"
)

const (
	maxBatchPickupKM = 1.5
	maxBatchDetourKM = 3.0
	batchScorePenKM  = 1.0
	unbatchedPenKM   = 100.0 // Must exceed widest radius (20 km) + activeLoadPenKM so idle/batch riders always win.
	activeLoadPenKM  = 1.5
	surgeCacheTTL    = 2 * time.Second
)

type SurgeStats struct {
	ReadyUnassigned int     `json:"ready_unassigned"`
	ActiveRiders    int     `json:"active_riders"`
	SurgeRatio      float64 `json:"surge_ratio"`
	SurgeMultiplier float64 `json:"surge_multiplier"`
}

// ComputeSurge derives surge_ratio and clamped surge_multiplier [1.0, 2.5].
func ComputeSurge(readyUnassigned, onlineWithCapacity int) SurgeStats {
	denom := onlineWithCapacity
	if denom < 1 {
		denom = 1
	}
	ratio := float64(readyUnassigned) / float64(denom)
	mult := 1.0 + math.Max(0, ratio-1.0)*0.5
	if mult > 2.5 {
		mult = 2.5
	}
	if mult < 1.0 {
		mult = 1.0
	}
	return SurgeStats{
		ReadyUnassigned: readyUnassigned,
		ActiveRiders:    onlineWithCapacity,
		SurgeRatio:      math.Round(ratio*100) / 100,
		SurgeMultiplier: math.Round(mult*100) / 100,
	}
}

type activeOrderInfo struct {
	Status  string
	Pickup  orders.Point
	Dropoff orders.Point
}

// BatchDetourKM evaluates whether a rider carrying one active order can batch a second order.
// Returns (extraDetourKM, eligible). Uses existing_pickup as anchor if READY, or riderPos if PICKED_UP.
func BatchDetourKM(existing activeOrderInfo, riderPos *orders.RiderLocationDTO, newPickup, newDropoff orders.Point) (float64, bool) {
	anchor := existing.Pickup
	if existing.Status == orders.StatusPickedUp {
		if riderPos == nil {
			return 0, false
		}
		anchor = orders.Point{Lat: riderPos.Lat, Lng: riderPos.Lng}
	}

	pickupDist := orders.HaversineKM(anchor.Lat, anchor.Lng, newPickup.Lat, newPickup.Lng)
	if pickupDist > maxBatchPickupKM {
		return 0, false
	}

	d1 := existing.Dropoff
	d2 := newDropoff
	base := orders.HaversineKM(anchor.Lat, anchor.Lng, d1.Lat, d1.Lng)
	opt1 := orders.HaversineKM(newPickup.Lat, newPickup.Lng, d1.Lat, d1.Lng) + orders.HaversineKM(d1.Lat, d1.Lng, d2.Lat, d2.Lng)
	opt2 := orders.HaversineKM(newPickup.Lat, newPickup.Lng, d2.Lat, d2.Lng) + orders.HaversineKM(d2.Lat, d2.Lng, d1.Lat, d1.Lng)
	detour := pickupDist + math.Min(opt1, opt2) - base
	if detour < 0 {
		detour = 0
	}
	return detour, detour <= maxBatchDetourKM
}

func (e *Engine) cachedSurge() SurgeStats {
	e.surgeMu.Lock()
	defer e.surgeMu.Unlock()
	if e.surgeAt.IsZero() {
		return ComputeSurge(0, 0)
	}
	return e.surgeCache
}

func (e *Engine) getSurgeStats(ctx context.Context) SurgeStats {
	e.surgeMu.Lock()
	if !e.surgeAt.IsZero() && time.Since(e.surgeAt) < surgeCacheTTL {
		st := e.surgeCache
		e.surgeMu.Unlock()
		return st
	}
	e.surgeMu.Unlock()

	var readyUnassigned int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE status = 'READY' AND assigned_rider_id IS NULL`).Scan(&readyUnassigned); err != nil {
		return e.cachedSurge()
	}

	// shortcut: capped at 500 most recent riders for surge ratio, scan in pages above 500 active free riders.
	rows, err := e.pool.Query(ctx, `SELECT id FROM riders WHERE active_count < capacity ORDER BY created_at DESC LIMIT 500`)
	if err != nil {
		return e.cachedSurge()
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return e.cachedSurge()
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return e.cachedSurge()
	}
	rows.Close()

	activeRiders := len(ids)
	if len(ids) > 0 && e.locStore != nil {
		n, err := e.locStore.OnlineCount(ctx, ids)
		if err != nil {
			return e.cachedSurge()
		}
		activeRiders = n
	}

	st := ComputeSurge(readyUnassigned, activeRiders)
	e.surgeMu.Lock()
	e.surgeCache = st
	e.surgeAt = time.Now()
	e.surgeMu.Unlock()
	return st
}

type StatsOutput struct {
	Body SurgeStats
}

func (e *Engine) RegisterStatsRoute(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "dispatch-stats",
		Method:      http.MethodGet,
		Path:        "/api/stats",
		Summary:     "Read-only dispatch surge metrics (ready unassigned orders, active riders, surge multiplier)",
		Tags:        []string{"Dispatch"},
	}, func(ctx context.Context, _ *struct{}) (*StatsOutput, error) {
		return &StatsOutput{Body: e.getSurgeStats(ctx)}, nil
	})
}
