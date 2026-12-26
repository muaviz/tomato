package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/orders"
)

type SSEHandler struct {
	pool     *pgxpool.Pool
	locStore *locations.Store
	authSvc  *auth.Service
	tokens   *auth.TokenManager
	hub      *Hub
	speedKMH float64
	hbEvery  time.Duration
}

func NewSSEHandler(
	pool *pgxpool.Pool,
	locStore *locations.Store,
	authSvc *auth.Service,
	tokens *auth.TokenManager,
	hub *Hub,
	speedKMH float64,
	heartbeat time.Duration,
) *SSEHandler {
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	return &SSEHandler{
		pool:     pool,
		locStore: locStore,
		authSvc:  authSvc,
		tokens:   tokens,
		hub:      hub,
		speedKMH: speedKMH,
		hbEvery:  heartbeat,
	}
}

type sseSnapshot struct {
	OrderID         string                   `json:"order_id"`
	Status          string                   `json:"status"`
	AssignedRiderID *string                  `json:"assigned_rider_id"`
	RiderLocation   *orders.RiderLocationDTO `json:"rider_location,omitempty"`
	ETAMinutes      *int                     `json:"eta_minutes"`
	DistanceKM      *float64                 `json:"distance_km,omitempty"`
	TS              string                   `json:"ts"`
}

type statusPubSubEvent struct {
	Type            string  `json:"type"`
	OrderID         string  `json:"order_id"`
	Status          string  `json:"status"`
	AssignedRiderID *string `json:"assigned_rider_id,omitempty"`
	TS              string  `json:"ts"`
}

func PublishStatusEvent(ctx context.Context, locStore *locations.Store, ev orders.StatusEvent) {
	payload, err := json.Marshal(statusPubSubEvent{
		Type:            "status_update",
		OrderID:         ev.OrderID,
		Status:          ev.Status,
		AssignedRiderID: ev.AssignedRiderID,
		TS:              ev.TS.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return
	}
	locStore.Publish(ctx, ev.OrderID, payload)
}

func (h *SSEHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	claims, err := h.authenticate(r)
	if err != nil {
		writeErr(w, err)
		return
	}

	orderID, err := uuid.Parse(strings.TrimSpace(chi.URLParam(r, "id")))
	if err != nil {
		apierr.WriteJSON(w, apierr.BadRequest("order id must be a valid UUID"))
		return
	}

	// Pre-flight DB-only existence & ownership check BEFORE Redis Subscribe or 200 text/event-stream headers.
	if _, _, _, err := h.loadOrderSnapshot(r.Context(), claims, orderID, false); err != nil {
		writeErr(w, err)
		return
	}

	// Subscribe BEFORE re-reading the snapshot so no event emitted between DB read and subscribe is lost.
	ch, unsub, err := h.hub.Subscribe(r.Context(), locations.OrderChannel(orderID.String()))
	if err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to subscribe to tracking stream"))
		return
	}
	defer unsub()

	snapshotReadStart := time.Now().UTC()
	snap, pickup, dropoff, err := h.loadOrderSnapshot(r.Context(), claims, orderID, true)
	if err != nil {
		writeErr(w, err)
		return
	}
	snap.TS = snapshotReadStart.Format(time.RFC3339Nano)

	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if err := writeSSE(rc, w, "retry: 3000\n\n"); err != nil {
		return
	}

	seq := 1
	if err := writeSSEEvent(rc, w, seq, "snapshot", snap); err != nil {
		return
	}
	if isTerminalStatus(snap.Status) {
		return
	}

	// Track mutable state in-memory so slim location_update events recompute ETA with zero DB/Redis calls.
	curStatus := snap.Status
	curRider := snap.AssignedRiderID
	curPos := snap.RiderLocation

	hb := time.NewTicker(h.hbEvery)
	defer hb.Stop()

	for {
		select {
		case <-r.Context().Done():
			return

		case <-hb.C:
			if err := writeSSE(rc, w, ": ping\n\n"); err != nil {
				return
			}

		case raw, ok := <-ch:
			if !ok {
				return
			}
			var base struct {
				Type string `json:"type"`
				TS   string `json:"ts"`
			}
			if err := json.Unmarshal(raw, &base); err != nil {
				continue
			}
			if ts, err := time.Parse(time.RFC3339Nano, base.TS); err == nil && ts.Before(snapshotReadStart) {
				continue
			}

			seq++
			switch base.Type {
			case "location_update":
				var le locations.LocationEvent
				if err := json.Unmarshal(raw, &le); err != nil {
					continue
				}
				if curRider == nil || le.RiderID != *curRider {
					continue
				}
				curPos = &orders.RiderLocationDTO{Lat: le.Lat, Lng: le.Lng, UpdatedAt: le.TS}
				eta, dist := ComputeETA(curStatus, curRider != nil, pickup, dropoff, curPos, h.speedKMH)
				out := sseSnapshot{
					OrderID:         orderID.String(),
					Status:          curStatus,
					AssignedRiderID: curRider,
					RiderLocation:   curPos,
					ETAMinutes:      eta,
					DistanceKM:      dist,
					TS:              le.TS,
				}
				if err := writeSSEEvent(rc, w, seq, "location_update", out); err != nil {
					return
				}

			case "status_update":
				var se statusPubSubEvent
				if err := json.Unmarshal(raw, &se); err != nil {
					continue
				}
				if r := statusRank(se.Status); r == 0 || r < statusRank(curStatus) {
					continue
				}
				curStatus = se.Status
				if se.AssignedRiderID != nil {
					curRider = se.AssignedRiderID
					if curPos == nil {
						if rid, err := uuid.Parse(*curRider); err == nil {
							if pos, ok := h.locStore.GetRiderPos(r.Context(), rid); ok {
								curPos = pos
							}
						}
					}
				}
				eta, dist := ComputeETA(curStatus, curRider != nil, pickup, dropoff, curPos, h.speedKMH)
				out := sseSnapshot{
					OrderID:         orderID.String(),
					Status:          curStatus,
					AssignedRiderID: curRider,
					RiderLocation:   curPos,
					ETAMinutes:      eta,
					DistanceKM:      dist,
					TS:              se.TS,
				}
				if err := writeSSEEvent(rc, w, seq, "status_update", out); err != nil {
					return
				}
				if isTerminalStatus(curStatus) {
					return
				}
			}
		}
	}
}

func (h *SSEHandler) authenticate(r *http.Request) (auth.Claims, error) {
	if authHeader := r.Header.Get("Authorization"); strings.TrimSpace(authHeader) != "" {
		return h.authSvc.AuthenticateHeader(authHeader)
	}
	if tok := strings.TrimSpace(r.URL.Query().Get("access_token")); tok != "" {
		c, err := h.tokens.Parse(tok)
		if err != nil {
			return auth.Claims{}, apierr.Unauthorized("invalid or expired token")
		}
		return c, nil
	}
	return auth.Claims{}, apierr.Unauthorized("missing Authorization Bearer header or access_token query param")
}

func (h *SSEHandler) loadOrderSnapshot(ctx context.Context, claims auth.Claims, orderID uuid.UUID, includePos bool) (sseSnapshot, orders.Point, orders.Point, error) {
	var (
		status        string
		customerID    uuid.UUID
		restOwnerID   uuid.UUID
		assignedRider *uuid.UUID
		pickup        orders.Point
		dropoff       orders.Point
	)
	err := h.pool.QueryRow(ctx, `
		SELECT o.status, o.customer_id, r.owner_id, o.assigned_rider_id,
		       o.pickup_lat, o.pickup_lng, o.dropoff_lat, o.dropoff_lng
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(&status, &customerID, &restOwnerID, &assignedRider, &pickup.Lat, &pickup.Lng, &dropoff.Lat, &dropoff.Lng)
	if errors.Is(err, pgx.ErrNoRows) {
		return sseSnapshot{}, orders.Point{}, orders.Point{}, apierr.NotFound("order not found")
	}
	if err != nil {
		return sseSnapshot{}, orders.Point{}, orders.Point{}, apierr.Internal("failed to load order")
	}

	allowed := claims.Role == auth.RoleAdmin ||
		(claims.Role == auth.RoleCustomer && claims.UserID == customerID) ||
		(claims.Role == auth.RoleRestaurant && claims.UserID == restOwnerID) ||
		(claims.Role == auth.RoleRider && claims.RiderID != nil && assignedRider != nil && *claims.RiderID == *assignedRider)
	if !allowed {
		return sseSnapshot{}, orders.Point{}, orders.Point{}, apierr.Forbidden("you do not have access to track this order")
	}

	var (
		riderIDStr *string
		riderPos   *orders.RiderLocationDTO
	)
	if assignedRider != nil {
		v := assignedRider.String()
		riderIDStr = &v
		if includePos {
			if pos, ok := h.locStore.GetRiderPos(ctx, *assignedRider); ok {
				riderPos = pos
			}
		}
	}
	eta, dist := ComputeETA(status, assignedRider != nil, pickup, dropoff, riderPos, h.speedKMH)
	return sseSnapshot{
		OrderID:         orderID.String(),
		Status:          status,
		AssignedRiderID: riderIDStr,
		RiderLocation:   riderPos,
		ETAMinutes:      eta,
		DistanceKM:      dist,
		TS:              time.Now().UTC().Format(time.RFC3339Nano),
	}, pickup, dropoff, nil
}

func writeErr(w http.ResponseWriter, err error) {
	var ae *apierr.APIError
	if errors.As(err, &ae) {
		apierr.WriteJSON(w, ae)
		return
	}
	apierr.WriteJSON(w, apierr.Internal("internal server error"))
}

func isTerminalStatus(status string) bool {
	return status == orders.StatusDelivered || status == orders.StatusCancelled
}

func statusRank(status string) int {
	switch status {
	case orders.StatusPlaced:
		return 1
	case orders.StatusAccepted:
		return 2
	case orders.StatusReady:
		return 3
	case orders.StatusPickedUp:
		return 4
	case orders.StatusDelivered, orders.StatusCancelled:
		return 5
	default:
		return 0
	}
}

func writeSSEEvent(rc *http.ResponseController, w http.ResponseWriter, id int, event string, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	frame := "id: " + strconv.Itoa(id) + "\nevent: " + event + "\ndata: " + string(b) + "\n\n"
	return writeSSE(rc, w, frame)
}

func writeSSE(rc *http.ResponseController, w http.ResponseWriter, frame string) error {
	_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := fmt.Fprint(w, frame); err != nil {
		return err
	}
	return rc.Flush()
}

func RegisterOpenAPI(api huma.API) {
	oapi := api.OpenAPI()
	if oapi.Paths == nil {
		oapi.Paths = map[string]*huma.PathItem{}
	}
	oapi.Paths["/api/orders/{id}/track"] = &huma.PathItem{
		Get: &huma.Operation{
			OperationID: "orders-track-sse",
			Summary:     "Live order tracking via Server-Sent Events (SSE)",
			Description: "Streams immediate `snapshot`, followed by `status_update` and `location_update` events with live recalculated `eta_minutes`, plus `: ping` heartbeats every ~15s. Closes on `DELIVERED`/`CANCELLED`.",
			Tags:        []string{"Tracking"},
			Security:    []map[string][]string{{"bearerAuth": {}}},
			Parameters: []*huma.Param{
				{Name: "id", In: "path", Required: true, Schema: &huma.Schema{Type: huma.TypeString, Format: "uuid"}},
				{Name: "access_token", In: "query", Required: false, Description: "Optional JWT fallback for browser EventSource clients", Schema: &huma.Schema{Type: huma.TypeString}},
			},
			Responses: map[string]*huma.Response{
				"200": {
					Description: "SSE event stream (text/event-stream)",
					Content: map[string]*huma.MediaType{
						"text/event-stream": {Schema: &huma.Schema{Type: huma.TypeString}},
					},
				},
				"401": {Description: "Unauthorized"},
				"403": {Description: "Forbidden"},
				"404": {Description: "Order not found"},
			},
		},
	}
}
