package support

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/orders"
	"github.com/muaviz/tomato/internal/tracking"
)

const DelayNoOrderFound = "NO_ORDER_FOUND"

var uuidPattern = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

type Service struct {
	pool     *pgxpool.Pool
	locStore *locations.Store
	authSvc  *auth.Service
	gemini   *GeminiClient
	speedKMH float64
	logger   *slog.Logger
}

func NewService(
	pool *pgxpool.Pool,
	locStore *locations.Store,
	authSvc *auth.Service,
	gemini *GeminiClient,
	speedKMH float64,
	logger *slog.Logger,
) *Service {
	return &Service{
		pool:     pool,
		locStore: locStore,
		authSvc:  authSvc,
		gemini:   gemini,
		speedKMH: speedKMH,
		logger:   logger,
	}
}

type AskInput struct {
	Authorization string `header:"Authorization"`
	Body          struct {
		OrderID  *string  `json:"order_id,omitempty"`
		Question string   `json:"question" minLength:"1" maxLength:"500"`
		_        struct{} `additionalProperties:"true"`
	}
}

type AskResponseBody struct {
	OrderID     *string        `json:"order_id"`
	Answer      string         `json:"answer"`
	Status      *string        `json:"status"`
	DelayReason string         `json:"delay_reason"`
	ETAMinutes  *int           `json:"eta_minutes"`
	Facts       map[string]any `json:"facts"`
	Source      string         `json:"source"`
}

type AskOutput struct {
	Body AskResponseBody
}

type orderSnapshot struct {
	ID              uuid.UUID
	CustomerID      uuid.UUID
	Status          string
	AssignedRiderID *uuid.UUID
	RiderLocation   *orders.RiderLocationDTO
	ETAMinutes      *int
	DelayReason     string
	ExpiredOffers   int
	PlacedAt        time.Time
	AcceptedAt      *time.Time
	ReadyAt         *time.Time
	AssignedAt      *time.Time
	PickedUpAt      *time.Time
	DeliveredAt     *time.Time
}

func (s *Service) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "support-ask",
		Method:      http.MethodPost,
		Path:        "/api/support/ask",
		Summary:     "Grounded AI order support with deterministic ops delay classification and fallback",
		Tags:        []string{"Support"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, s.Ask)
}

func (s *Service) Ask(ctx context.Context, input *AskInput) (*AskOutput, error) {
	claims, err := s.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	if claims.Role != auth.RoleCustomer && claims.Role != auth.RoleAdmin {
		return nil, apierr.Forbidden("only customers and admins can use AI support")
	}

	question := strings.TrimSpace(input.Body.Question)
	if question == "" {
		return nil, apierr.BadRequest("question is required")
	}

	orderID, found, err := s.resolveOrderID(ctx, claims, input.Body.OrderID, question)
	if err != nil {
		return nil, err
	}
	if !found {
		return &AskOutput{Body: AskResponseBody{
			OrderID:     nil,
			Answer:      "I could not find any order on your account yet.",
			Status:      nil,
			DelayReason: DelayNoOrderFound,
			ETAMinutes:  nil,
			Facts:       map[string]any{"found": false},
			Source:      "fallback",
		}}, nil
	}

	// Pre-LLM authorization check saves API quota and blocks cross-account prompt injection.
	snap, err := s.getOrderSnapshot(ctx, claims, orderID)
	if err != nil {
		return nil, err
	}

	facts := snapshotToFacts(snap)
	orderIDStr := snap.ID.String()
	statusStr := snap.Status
	source := "fallback"
	answer := buildFallbackAnswer(snap)

	if s.gemini.Configured() {
		llmAnswer, llmErr := s.gemini.AskGrounded(
			ctx,
			orderIDStr,
			question,
			func(toolCtx context.Context) (map[string]any, string, string, error) {
				// Re-check authorization inside the tool itself and keep response aligned with fresh facts.
				fresh, err := s.getOrderSnapshot(toolCtx, claims, orderID)
				if err != nil {
					return nil, "", "", err
				}
				snap = fresh
				facts = snapshotToFacts(fresh)
				statusStr = fresh.Status
				return facts, fresh.Status, fresh.DelayReason, nil
			},
		)
		if llmErr == nil {
			answer = llmAnswer
			source = "gemini"
		} else {
			answer = buildFallbackAnswer(snap)
			s.logger.Warn("support_gemini_fallback", "order_id", orderIDStr, "error", llmErr)
		}
	}

	return &AskOutput{Body: AskResponseBody{
		OrderID:     &orderIDStr,
		Answer:      answer,
		Status:      &statusStr,
		DelayReason: snap.DelayReason,
		ETAMinutes:  snap.ETAMinutes,
		Facts:       facts,
		Source:      source,
	}}, nil
}

func (s *Service) resolveOrderID(ctx context.Context, claims auth.Claims, explicit *string, question string) (uuid.UUID, bool, error) {
	if explicit != nil && strings.TrimSpace(*explicit) != "" {
		id, err := uuid.Parse(strings.TrimSpace(*explicit))
		if err != nil {
			return uuid.Nil, false, apierr.BadRequest("order_id must be a valid UUID")
		}
		return id, true, nil
	}
	if match := uuidPattern.FindString(question); match != "" {
		if id, err := uuid.Parse(match); err == nil {
			return id, true, nil
		}
	}
	if claims.Role == auth.RoleAdmin {
		return uuid.Nil, false, apierr.BadRequest("order_id is required for admin queries")
	}
	var latest uuid.UUID
	err := s.pool.QueryRow(ctx, `
		SELECT id FROM orders WHERE customer_id = $1 ORDER BY placed_at DESC LIMIT 1
	`, claims.UserID).Scan(&latest)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, apierr.Internal("failed to look up latest order")
	}
	return latest, true, nil
}

func (s *Service) getOrderSnapshot(ctx context.Context, claims auth.Claims, orderID uuid.UUID) (orderSnapshot, error) {
	var (
		snap          orderSnapshot
		pickup        orders.Point
		dropoff       orders.Point
	)
	err := s.pool.QueryRow(ctx, `
		SELECT o.id, o.customer_id, o.status, o.assigned_rider_id,
		       o.pickup_lat, o.pickup_lng, o.dropoff_lat, o.dropoff_lng,
		       o.placed_at, o.accepted_at, o.ready_at, o.assigned_at, o.picked_up_at, o.delivered_at,
		       (SELECT count(*) FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'EXPIRED')
		FROM orders o
		WHERE o.id = $1
	`, orderID).Scan(
		&snap.ID, &snap.CustomerID, &snap.Status, &snap.AssignedRiderID,
		&pickup.Lat, &pickup.Lng, &dropoff.Lat, &dropoff.Lng,
		&snap.PlacedAt, &snap.AcceptedAt, &snap.ReadyAt, &snap.AssignedAt, &snap.PickedUpAt, &snap.DeliveredAt,
		&snap.ExpiredOffers,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return orderSnapshot{}, apierr.NotFound("order not found")
	}
	if err != nil {
		return orderSnapshot{}, apierr.Internal("failed to load order")
	}

	if claims.Role != auth.RoleAdmin && snap.CustomerID != claims.UserID {
		return orderSnapshot{}, apierr.Forbidden("you do not have access to this order")
	}

	if snap.AssignedRiderID != nil && s.locStore != nil {
		if pos, ok := s.locStore.GetRiderPos(ctx, *snap.AssignedRiderID); ok {
			snap.RiderLocation = pos
		}
	}
	snap.ETAMinutes, _ = tracking.ComputeETA(snap.Status, snap.AssignedRiderID != nil, pickup, dropoff, snap.RiderLocation, s.speedKMH)
	snap.DelayReason = orders.ClassifyDelay(orders.DelayInput{
		Status:        snap.Status,
		HasRider:      snap.AssignedRiderID != nil,
		PlacedAt:      snap.PlacedAt,
		AcceptedAt:    snap.AcceptedAt,
		ReadyAt:       snap.ReadyAt,
		AssignedAt:    snap.AssignedAt,
		PickedUpAt:    snap.PickedUpAt,
		DeliveredAt:   snap.DeliveredAt,
		ExpiredOffers: snap.ExpiredOffers,
		PickupLat:     pickup.Lat,
		PickupLng:     pickup.Lng,
		DropoffLat:    dropoff.Lat,
		DropoffLng:    dropoff.Lng,
		AvgSpeedKMH:   s.speedKMH,
		Now:           time.Now().UTC(),
	})
	return snap, nil
}

func snapshotToFacts(snap orderSnapshot) map[string]any {
	facts := map[string]any{
		"order_id":       snap.ID.String(),
		"status":         snap.Status,
		"delay_reason":   snap.DelayReason,
		"rider_assigned": snap.AssignedRiderID != nil,
		"expired_offers": snap.ExpiredOffers,
		"placed_at":      snap.PlacedAt.UTC().Format(time.RFC3339),
	}
	if snap.ETAMinutes != nil {
		facts["eta_minutes"] = *snap.ETAMinutes
	}
	if snap.RiderLocation != nil {
		facts["rider_location"] = map[string]any{
			"lat":        snap.RiderLocation.Lat,
			"lng":        snap.RiderLocation.Lng,
			"updated_at": snap.RiderLocation.UpdatedAt,
		}
	}
	if snap.AcceptedAt != nil {
		facts["accepted_at"] = snap.AcceptedAt.UTC().Format(time.RFC3339)
	}
	if snap.ReadyAt != nil {
		facts["ready_at"] = snap.ReadyAt.UTC().Format(time.RFC3339)
	}
	if snap.AssignedAt != nil {
		facts["assigned_at"] = snap.AssignedAt.UTC().Format(time.RFC3339)
	}
	if snap.PickedUpAt != nil {
		facts["picked_up_at"] = snap.PickedUpAt.UTC().Format(time.RFC3339)
	}
	if snap.DeliveredAt != nil {
		facts["delivered_at"] = snap.DeliveredAt.UTC().Format(time.RFC3339)
	}
	return facts
}

func buildFallbackAnswer(snap orderSnapshot) string {
	etaPart := ""
	if snap.ETAMinutes != nil && *snap.ETAMinutes > 0 {
		etaPart = fmt.Sprintf(" Estimated arrival is about %d minutes.", *snap.ETAMinutes)
	}

	var statusMsg string
	switch snap.Status {
	case orders.StatusPlaced:
		statusMsg = "Your order is PLACED and awaiting payment confirmation."
	case orders.StatusAccepted:
		statusMsg = "Your order is ACCEPTED and being prepared by the restaurant."
	case orders.StatusReady:
		if snap.AssignedRiderID != nil {
			statusMsg = "Your order is READY and a rider has been assigned to pick it up."
		} else {
			statusMsg = "Your order is READY and we are assigning a nearby rider."
		}
	case orders.StatusPickedUp:
		statusMsg = "Your order has been PICKED_UP and is on the way to you."
	case orders.StatusDelivered:
		statusMsg = "Your order has been DELIVERED."
	case orders.StatusCancelled:
		statusMsg = "Your order has been CANCELLED."
	default:
		statusMsg = fmt.Sprintf("Your order status is %s.", snap.Status)
	}

	delayMsg := ""
	switch snap.DelayReason {
	case orders.DelayWaitingPayment:
		delayMsg = " It appears delayed because payment has not completed yet (WAITING_FOR_PAYMENT)."
	case orders.DelayRestaurantPrep:
		delayMsg = " It is taking longer than usual at the restaurant (RESTAURANT_PREP_DELAY)."
	case orders.DelayNoRider:
		delayMsg = " There are currently no available riders nearby (NO_RIDER_AVAILABLE)."
	case orders.DelayWaitingRider:
		delayMsg = " We are still matching a rider for pickup (WAITING_FOR_RIDER)."
	case orders.DelayRiderPickup:
		delayMsg = " The assigned rider is taking longer than usual to pick up the order (RIDER_PICKUP_DELAY)."
	case orders.DelayTransit:
		delayMsg = " Delivery is taking longer than estimated in transit (TRANSIT_DELAY)."
	case orders.DelayDeliveredLate:
		delayMsg = " It was delivered later than our 45-minute target (DELIVERED_LATE)."
	}
	return statusMsg + etaPart + delayMsg
}
