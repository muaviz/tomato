package orders

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/money"
)

const (
	maxIdempotencyKeyLen = 255
	maxItemsPerOrder     = 100
	maxItemQty           = 1000
)

type Point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type PointInput struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type ItemDTO struct {
	Name  string       `json:"name"`
	Qty   int          `json:"qty"`
	Price money.Amount `json:"price"`
}

type RiderLocationDTO struct {
	Lat       float64 `json:"lat"`
	Lng       float64 `json:"lng"`
	UpdatedAt string  `json:"updated_at"`
}

type OrderDTO struct {
	ID              string            `json:"id"`
	Status          string            `json:"status"`
	Total           money.Amount      `json:"total"`
	CustomerID      string            `json:"customer_id"`
	RestaurantID    string            `json:"restaurant_id"`
	AssignedRiderID *string           `json:"assigned_rider_id"`
	Items           []ItemDTO         `json:"items"`
	Pickup          Point             `json:"pickup"`
	Dropoff         Point             `json:"dropoff"`
	Address         string            `json:"address"`
	ETAMinutes      *int              `json:"eta_minutes"`
	DelayReason     string            `json:"delay_reason"`
	RiderLocation   *RiderLocationDTO `json:"rider_location,omitempty"`
	PlacedAt        time.Time         `json:"placed_at"`
	AcceptedAt      *time.Time        `json:"accepted_at,omitempty"`
	ReadyAt         *time.Time        `json:"ready_at,omitempty"`
	AssignedAt      *time.Time        `json:"assigned_at,omitempty"`
	PickedUpAt      *time.Time        `json:"picked_up_at,omitempty"`
	DeliveredAt     *time.Time        `json:"delivered_at,omitempty"`
	CancelledAt     *time.Time        `json:"cancelled_at,omitempty"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

type StatusEvent struct {
	OrderID         string
	Status          string
	AssignedRiderID *string
	TS              time.Time
}

type Hooks struct {
	OnReady        func()
	OnRiderFreed   func(ctx context.Context, riderID, orderID uuid.UUID)
	OnStatusChange func(ctx context.Context, ev StatusEvent)
	GetRiderPos    func(ctx context.Context, riderID uuid.UUID) (*RiderLocationDTO, bool)
	ComputeETA     func(status string, hasRider bool, pickup, dropoff Point, riderPos *RiderLocationDTO) *int
}

type Service struct {
	pool        *pgxpool.Pool
	authSvc     *auth.Service
	avgSpeedKMH float64
	hooks       Hooks
}

func NewService(pool *pgxpool.Pool, authSvc *auth.Service, avgSpeedKMH float64, hooks Hooks) *Service {
	return &Service{
		pool:        pool,
		authSvc:     authSvc,
		avgSpeedKMH: avgSpeedKMH,
		hooks:       hooks,
	}
}

func (s *Service) SetHooks(hooks Hooks) {
	s.hooks = hooks
}

type CreateOrderInput struct {
	Authorization  string `header:"Authorization"`
	IdempotencyKey string `header:"Idempotency-Key"`
	Body           struct {
		RestaurantID string       `json:"restaurant_id" minLength:"1"`
		Dropoff      *PointInput  `json:"dropoff"`
		Address      string       `json:"address,omitempty" maxLength:"500"`
		Items        []ItemDTO    `json:"items,omitempty"`
		Total        *money.Amount `json:"total,omitempty"`
		_            struct{}     `additionalProperties:"true"`
	}
}

type CreateOrderOutput struct {
	Status             int
	IdempotentReplayed string `header:"Idempotent-Replayed,omitempty"`
	Body               OrderDTO
}

type GetOrderInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
}

type OrderOutput struct {
	Body OrderDTO
}

type UpdateStatusInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
	Body          struct {
		Status string   `json:"status" minLength:"1"`
		Reason string   `json:"reason,omitempty" maxLength:"200"`
		_      struct{} `additionalProperties:"true"`
	}
}

func (s *Service) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:   "orders-create",
		Method:        http.MethodPost,
		Path:          "/api/orders",
		Summary:       "Create a new order (idempotent via Idempotency-Key header)",
		Tags:          []string{"Orders"},
		DefaultStatus: http.StatusCreated,
		Security:      []map[string][]string{{"bearerAuth": {}}},
	}, s.Create)

	huma.Register(api, huma.Operation{
		OperationID: "orders-get",
		Method:      http.MethodGet,
		Path:        "/api/orders/{id}",
		Summary:     "Fetch order details, status, total, ETA, and ops delay reason",
		Tags:        []string{"Orders"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, s.Get)

	huma.Register(api, huma.Operation{
		OperationID: "orders-update-status",
		Method:      http.MethodPost,
		Path:        "/api/orders/{id}/status",
		Summary:     "Transition order status following strict state machine rules",
		Tags:        []string{"Orders"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, s.UpdateStatus)
}

func (s *Service) Create(ctx context.Context, input *CreateOrderInput) (*CreateOrderOutput, error) {
	claims, err := s.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	if claims.Role != auth.RoleCustomer {
		return nil, apierr.Forbidden("only customers can create orders")
	}

	idemKey := strings.TrimSpace(input.IdempotencyKey)
	if idemKey == "" {
		return nil, apierr.IdempotencyKeyMissing()
	}
	if len(idemKey) > maxIdempotencyKeyLen {
		return nil, apierr.BadRequest("Idempotency-Key exceeds 255 characters")
	}

	restID, err := uuid.Parse(strings.TrimSpace(input.Body.RestaurantID))
	if err != nil {
		return nil, apierr.BadRequest("restaurant_id must be a valid UUID")
	}
	if input.Body.Dropoff == nil || input.Body.Dropoff.Lat == nil || input.Body.Dropoff.Lng == nil ||
		!validCoords(*input.Body.Dropoff.Lat, *input.Body.Dropoff.Lng) {
		return nil, apierr.InvalidCoordinates("dropoff.lat must be in [-90,90] and dropoff.lng in [-180,180]")
	}
	dropoff := Point{Lat: *input.Body.Dropoff.Lat, Lng: *input.Body.Dropoff.Lng}
	address := strings.TrimSpace(input.Body.Address)

	items := make([]ItemDTO, 0, len(input.Body.Items))
	if len(input.Body.Items) > maxItemsPerOrder {
		return nil, apierr.BadRequest("too many items (max 100)")
	}
	var itemsTotal int64
	for _, it := range input.Body.Items {
		name := strings.TrimSpace(it.Name)
		if name == "" || len(name) > 200 {
			return nil, apierr.BadRequest("each item name must be 1..200 characters")
		}
		if it.Qty <= 0 || it.Qty > maxItemQty {
			return nil, apierr.BadRequest("each item qty must be between 1 and 1000")
		}
		if it.Price.Cents < 0 || it.Price.Cents > money.MaxCents {
			return nil, apierr.BadRequest("invalid item price")
		}
		if it.Price.Cents > money.MaxCents/int64(it.Qty) {
			return nil, apierr.BadRequest("item total overflow")
		}
		lineTotal := it.Price.Cents * int64(it.Qty)
		if itemsTotal > money.MaxCents-lineTotal {
			return nil, apierr.BadRequest("order total overflow")
		}
		itemsTotal += lineTotal
		items = append(items, ItemDTO{Name: name, Qty: it.Qty, Price: it.Price})
	}

	var totalCents int64
	if input.Body.Total != nil {
		totalCents = input.Body.Total.Cents
	} else {
		totalCents = itemsTotal
	}
	if totalCents <= 0 || totalCents > money.MaxCents {
		return nil, apierr.BadRequest("order total must be greater than 0")
	}

	reqHash := computeRequestHash(restID, dropoff, address, items, totalCents)
	itemsJSON, err := json.Marshal(items)
	if err != nil {
		return nil, apierr.Internal("failed to encode items")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, apierr.Internal("failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var pickup Point
	if err := tx.QueryRow(ctx, `SELECT lat, lng FROM restaurants WHERE id = $1`, restID).Scan(&pickup.Lat, &pickup.Lng); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, apierr.NotFound("restaurant not found")
		}
		return nil, apierr.Internal("failed to load restaurant")
	}

	orderID := uuid.New()
	var placedAt, updatedAt time.Time
	if err := tx.QueryRow(ctx, `
		INSERT INTO orders (
			id, customer_id, restaurant_id, status, total, items,
			pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, address
		)
		VALUES ($1, $2, $3, $4, ($5::NUMERIC / 100.0), $6::jsonb, $7, $8, $9, $10, $11)
		RETURNING placed_at, updated_at
	`, orderID, claims.UserID, restID, StatusPlaced, totalCents, string(itemsJSON),
		pickup.Lat, pickup.Lng, dropoff.Lat, dropoff.Lng, address,
	).Scan(&placedAt, &updatedAt); err != nil {
		return nil, apierr.Internal("failed to create order")
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, NULL, $2, $3, $4, 'ORDER_PLACED')
	`, orderID, StatusPlaced, claims.UserID, claims.Role); err != nil {
		return nil, apierr.Internal("failed to record order event")
	}

	dto := OrderDTO{
		ID:           orderID.String(),
		Status:       StatusPlaced,
		Total:        money.Amount{Cents: totalCents},
		CustomerID:   claims.UserID.String(),
		RestaurantID: restID.String(),
		Items:        items,
		Pickup:       pickup,
		Dropoff:      dropoff,
		Address:      address,
		DelayReason:  DelayOnTime,
		PlacedAt:     placedAt,
		UpdatedAt:    updatedAt,
	}
	respJSON, err := json.Marshal(dto)
	if err != nil {
		return nil, apierr.Internal("failed to encode response")
	}

	var insertedID uuid.UUID
	err = tx.QueryRow(ctx, `
		INSERT INTO order_idempotency (customer_id, key, request_hash, order_id, status_code, response_body)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb)
		ON CONFLICT (customer_id, key) DO NOTHING
		RETURNING order_id
	`, claims.UserID, idemKey, reqHash, orderID, http.StatusCreated, string(respJSON)).Scan(&insertedID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.Internal("failed to store idempotency record")
	}

	if errors.Is(err, pgx.ErrNoRows) {
		// Another request with the same (customer_id, key) won the race; discard our duplicate order.
		_ = tx.Rollback(ctx)
		return s.replayIdempotent(ctx, claims.UserID, idemKey, reqHash)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, apierr.Internal("failed to commit order")
	}
	return &CreateOrderOutput{Status: http.StatusCreated, Body: dto}, nil
}

func (s *Service) replayIdempotent(ctx context.Context, customerID uuid.UUID, key, reqHash string) (*CreateOrderOutput, error) {
	var (
		storedHash string
		statusCode int
		respBytes  []byte
	)
	if err := s.pool.QueryRow(ctx, `
		SELECT request_hash, status_code, response_body
		FROM order_idempotency
		WHERE customer_id = $1 AND key = $2
	`, customerID, key).Scan(&storedHash, &statusCode, &respBytes); err != nil {
		return nil, apierr.Internal("failed to load idempotency record")
	}
	if storedHash != reqHash {
		return nil, apierr.IdempotencyConflict("Idempotency-Key was already used with a different request payload")
	}
	var dto OrderDTO
	if err := json.Unmarshal(respBytes, &dto); err != nil {
		return nil, apierr.Internal("failed to decode stored idempotent response")
	}
	if dto.Items == nil {
		dto.Items = make([]ItemDTO, 0)
	}
	return &CreateOrderOutput{
		Status:             statusCode,
		IdempotentReplayed: "true",
		Body:               dto,
	}, nil
}

func (s *Service) Get(ctx context.Context, input *GetOrderInput) (*OrderOutput, error) {
	claims, err := s.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	orderID, err := uuid.Parse(strings.TrimSpace(input.ID))
	if err != nil {
		return nil, apierr.BadRequest("order id must be a valid UUID")
	}

	dto, ownerID, expiredOffers, err := s.loadOrder(ctx, orderID)
	if err != nil {
		return nil, err
	}
	if !s.canReadOrder(claims, dto, ownerID) {
		return nil, apierr.Forbidden("you do not have access to this order")
	}

	var riderPos *RiderLocationDTO
	hasRider := dto.AssignedRiderID != nil
	if hasRider && s.hooks.GetRiderPos != nil {
		if rid, err := uuid.Parse(*dto.AssignedRiderID); err == nil {
			if pos, ok := s.hooks.GetRiderPos(ctx, rid); ok {
				riderPos = pos
				dto.RiderLocation = pos
			}
		}
	}
	if s.hooks.ComputeETA != nil {
		dto.ETAMinutes = s.hooks.ComputeETA(dto.Status, hasRider, dto.Pickup, dto.Dropoff, riderPos)
	}
	dto.DelayReason = ClassifyDelay(DelayInput{
		Status:        dto.Status,
		HasRider:      hasRider,
		PlacedAt:      dto.PlacedAt,
		AcceptedAt:    dto.AcceptedAt,
		ReadyAt:       dto.ReadyAt,
		AssignedAt:    dto.AssignedAt,
		PickedUpAt:    dto.PickedUpAt,
		DeliveredAt:   dto.DeliveredAt,
		ExpiredOffers: expiredOffers,
		PickupLat:     dto.Pickup.Lat,
		PickupLng:     dto.Pickup.Lng,
		DropoffLat:    dto.Dropoff.Lat,
		DropoffLng:    dto.Dropoff.Lng,
		AvgSpeedKMH:   s.avgSpeedKMH,
		Now:           time.Now().UTC(),
	})

	return &OrderOutput{Body: dto}, nil
}

func (s *Service) UpdateStatus(ctx context.Context, input *UpdateStatusInput) (*OrderOutput, error) {
	claims, err := s.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	orderID, err := uuid.Parse(strings.TrimSpace(input.ID))
	if err != nil {
		return nil, apierr.BadRequest("order id must be a valid UUID")
	}
	target := strings.ToUpper(strings.TrimSpace(input.Body.Status))
	if target == "" {
		return nil, apierr.BadRequest("status is required")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, apierr.Internal("failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		currentStatus string
		customerID    uuid.UUID
		restaurantID  uuid.UUID
		restOwnerID   uuid.UUID
		assignedRider *uuid.UUID
	)
	err = tx.QueryRow(ctx, `
		SELECT o.status, o.customer_id, o.restaurant_id, r.owner_id, o.assigned_rider_id
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
		FOR UPDATE OF o
	`, orderID).Scan(&currentStatus, &customerID, &restaurantID, &restOwnerID, &assignedRider)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("order not found")
	}
	if err != nil {
		return nil, apierr.Internal("failed to load order")
	}

	// Mandatory check order: 404 existence -> 403 ownership -> 409 transition -> 403 role for transition.
	isAdmin := claims.Role == auth.RoleAdmin
	isOwnerCustomer := claims.Role == auth.RoleCustomer && claims.UserID == customerID
	isOwnerRestaurant := claims.Role == auth.RoleRestaurant && claims.UserID == restOwnerID
	isAssignedRider := claims.Role == auth.RoleRider && claims.RiderID != nil && assignedRider != nil && *claims.RiderID == *assignedRider
	if !isAdmin && !isOwnerCustomer && !isOwnerRestaurant && !isAssignedRider {
		return nil, apierr.Forbidden("you do not have access to update this order")
	}

	if !IsValidManualTransition(currentStatus, target) {
		return nil, apierr.InvalidTransition("cannot transition order from " + currentStatus + " to " + target)
	}
	if !RoleAllowedForTransition(currentStatus, target, claims.Role) {
		return nil, apierr.Forbidden("role " + claims.Role + " cannot transition order from " + currentStatus + " to " + target)
	}
	if currentStatus == StatusReady && target == StatusPickedUp && assignedRider == nil {
		return nil, apierr.InvalidTransition("cannot pick up an order with no assigned rider")
	}

	var freedRider *uuid.UUID
	switch target {
	case StatusReady:
		if _, err := tx.Exec(ctx,
			`UPDATE orders SET status = $2, ready_at = NOW(), updated_at = NOW() WHERE id = $1`,
			orderID, target,
		); err != nil {
			return nil, apierr.Internal("failed to mark order READY")
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
			VALUES ($1, NOW(), NULL, NOW())
			ON CONFLICT (order_id) DO UPDATE SET next_attempt_at = NOW(), locked_until = NULL, updated_at = NOW()
		`, orderID); err != nil {
			return nil, apierr.Internal("failed to enqueue dispatch job")
		}

	case StatusPickedUp:
		if _, err := tx.Exec(ctx,
			`UPDATE orders SET status = $2, picked_up_at = NOW(), updated_at = NOW() WHERE id = $1`,
			orderID, target,
		); err != nil {
			return nil, apierr.Internal("failed to mark order PICKED_UP")
		}
		if _, err := tx.Exec(ctx,
			`UPDATE dispatch_offers SET status = 'CANCELLED', resolved_at = NOW() WHERE order_id = $1 AND status = 'PENDING'`,
			orderID,
		); err != nil {
			return nil, apierr.Internal("failed to cancel pending offers")
		}
		if _, err := tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id = $1`, orderID); err != nil {
			return nil, apierr.Internal("failed to delete dispatch job")
		}

	case StatusDelivered:
		if _, err := tx.Exec(ctx,
			`UPDATE orders SET status = $2, delivered_at = NOW(), updated_at = NOW() WHERE id = $1`,
			orderID, target,
		); err != nil {
			return nil, apierr.Internal("failed to mark order DELIVERED")
		}
		if assignedRider != nil {
			if _, err := tx.Exec(ctx,
				`UPDATE riders SET active_count = active_count - 1 WHERE id = $1 AND active_count > 0`,
				*assignedRider,
			); err != nil {
				return nil, apierr.Internal("failed to release rider capacity")
			}
			freedRider = assignedRider
		}

	case StatusCancelled:
		if _, err := tx.Exec(ctx,
			`UPDATE orders SET status = $2, cancelled_at = NOW(), updated_at = NOW() WHERE id = $1`,
			orderID, target,
		); err != nil {
			return nil, apierr.Internal("failed to cancel order")
		}
		if _, err := tx.Exec(ctx,
			`UPDATE dispatch_offers SET status = 'CANCELLED', resolved_at = NOW() WHERE order_id = $1 AND status = 'PENDING'`,
			orderID,
		); err != nil {
			return nil, apierr.Internal("failed to cancel pending offers")
		}
		if assignedRider != nil {
			if _, err := tx.Exec(ctx,
				`UPDATE riders SET active_count = active_count - 1 WHERE id = $1 AND active_count > 0`,
				*assignedRider,
			); err != nil {
				return nil, apierr.Internal("failed to release rider capacity")
			}
			freedRider = assignedRider
		}
		if _, err := tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id = $1`, orderID); err != nil {
			return nil, apierr.Internal("failed to delete dispatch job")
		}
	}

	reason := strings.TrimSpace(input.Body.Reason)
	if reason == "" {
		reason = "STATUS_" + target
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, orderID, currentStatus, target, claims.UserID, claims.Role, reason); err != nil {
		return nil, apierr.Internal("failed to record order event")
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, apierr.Internal("failed to commit status transition")
	}

	if target == StatusReady && s.hooks.OnReady != nil {
		s.hooks.OnReady()
	}
	if freedRider != nil && s.hooks.OnRiderFreed != nil {
		s.hooks.OnRiderFreed(ctx, *freedRider, orderID)
	}
	if s.hooks.OnStatusChange != nil {
		var ridStr *string
		if assignedRider != nil {
			v := assignedRider.String()
			ridStr = &v
		}
		s.hooks.OnStatusChange(ctx, StatusEvent{
			OrderID:         orderID.String(),
			Status:          target,
			AssignedRiderID: ridStr,
			TS:              time.Now().UTC(),
		})
	}

	dto, _, expiredOffers, err := s.loadOrder(ctx, orderID)
	if err != nil {
		return nil, err
	}
	dto.DelayReason = ClassifyDelay(DelayInput{
		Status:        dto.Status,
		HasRider:      dto.AssignedRiderID != nil,
		PlacedAt:      dto.PlacedAt,
		AcceptedAt:    dto.AcceptedAt,
		ReadyAt:       dto.ReadyAt,
		AssignedAt:    dto.AssignedAt,
		PickedUpAt:    dto.PickedUpAt,
		DeliveredAt:   dto.DeliveredAt,
		ExpiredOffers: expiredOffers,
		PickupLat:     dto.Pickup.Lat,
		PickupLng:     dto.Pickup.Lng,
		DropoffLat:    dto.Dropoff.Lat,
		DropoffLng:    dto.Dropoff.Lng,
		AvgSpeedKMH:   s.avgSpeedKMH,
		Now:           time.Now().UTC(),
	})
	return &OrderOutput{Body: dto}, nil
}

func (s *Service) loadOrder(ctx context.Context, orderID uuid.UUID) (OrderDTO, uuid.UUID, int, error) {
	var (
		dto           OrderDTO
		customerID    uuid.UUID
		restaurantID  uuid.UUID
		restOwnerID   uuid.UUID
		assignedRider *uuid.UUID
		totalCents    int64
		itemsRaw      []byte
		expiredOffers int
	)
	err := s.pool.QueryRow(ctx, `
		SELECT o.id, o.status, ROUND(o.total * 100)::BIGINT,
		       o.customer_id, o.restaurant_id, r.owner_id, o.assigned_rider_id,
		       o.items, o.pickup_lat, o.pickup_lng, o.dropoff_lat, o.dropoff_lng, o.address,
		       o.placed_at, o.accepted_at, o.ready_at, o.assigned_at, o.picked_up_at, o.delivered_at, o.cancelled_at, o.updated_at,
		       (SELECT count(*) FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'EXPIRED')
		FROM orders o
		JOIN restaurants r ON r.id = o.restaurant_id
		WHERE o.id = $1
	`, orderID).Scan(
		&orderID, &dto.Status, &totalCents,
		&customerID, &restaurantID, &restOwnerID, &assignedRider,
		&itemsRaw, &dto.Pickup.Lat, &dto.Pickup.Lng, &dto.Dropoff.Lat, &dto.Dropoff.Lng, &dto.Address,
		&dto.PlacedAt, &dto.AcceptedAt, &dto.ReadyAt, &dto.AssignedAt, &dto.PickedUpAt, &dto.DeliveredAt, &dto.CancelledAt, &dto.UpdatedAt,
		&expiredOffers,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return OrderDTO{}, uuid.Nil, 0, apierr.NotFound("order not found")
	}
	if err != nil {
		return OrderDTO{}, uuid.Nil, 0, apierr.Internal("failed to load order")
	}

	dto.ID = orderID.String()
	dto.Total = money.Amount{Cents: totalCents}
	dto.CustomerID = customerID.String()
	dto.RestaurantID = restaurantID.String()
	if assignedRider != nil {
		v := assignedRider.String()
		dto.AssignedRiderID = &v
	}
	dto.Items = make([]ItemDTO, 0)
	if len(itemsRaw) > 0 {
		_ = json.Unmarshal(itemsRaw, &dto.Items)
	}
	return dto, restOwnerID, expiredOffers, nil
}

func (s *Service) canReadOrder(claims auth.Claims, dto OrderDTO, restOwnerID uuid.UUID) bool {
	switch claims.Role {
	case auth.RoleAdmin:
		return true
	case auth.RoleCustomer:
		return claims.UserID.String() == dto.CustomerID
	case auth.RoleRestaurant:
		return claims.UserID == restOwnerID
	case auth.RoleRider:
		return claims.RiderID != nil && dto.AssignedRiderID != nil && claims.RiderID.String() == *dto.AssignedRiderID
	default:
		return false
	}
}

func computeRequestHash(restID uuid.UUID, dropoff Point, address string, items []ItemDTO, totalCents int64) string {
	type canonItem struct {
		Name  string `json:"name"`
		Qty   int    `json:"qty"`
		Price int64  `json:"price_cents"`
	}
	ci := make([]canonItem, 0, len(items))
	for _, it := range items {
		ci = append(ci, canonItem{Name: it.Name, Qty: it.Qty, Price: it.Price.Cents})
	}
	canon := struct {
		RestaurantID string      `json:"restaurant_id"`
		DropoffLat   string      `json:"dropoff_lat"`
		DropoffLng   string      `json:"dropoff_lng"`
		Address      string      `json:"address"`
		Items        []canonItem `json:"items"`
		TotalCents   int64       `json:"total_cents"`
	}{
		RestaurantID: restID.String(),
		DropoffLat:   strconv.FormatFloat(dropoff.Lat, 'f', -1, 64),
		DropoffLng:   strconv.FormatFloat(dropoff.Lng, 'f', -1, 64),
		Address:      address,
		Items:        ci,
		TotalCents:   totalCents,
	}
	raw, _ := json.Marshal(canon)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func validCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}
