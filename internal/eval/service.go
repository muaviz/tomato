package eval

import (
	"context"
	"fmt"
	"math"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
)

const maxActorsPerKind = 500

type Service struct {
	pool    *pgxpool.Pool
	tokens  *auth.TokenManager
	enabled bool
}

func NewService(pool *pgxpool.Pool, tokens *auth.TokenManager, enabled bool) *Service {
	return &Service{pool: pool, tokens: tokens, enabled: enabled}
}

type NearPoint struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

type ActorsInput struct {
	Body struct {
		Riders        int        `json:"riders" minimum:"0" maximum:"500"`
		Restaurants   int        `json:"restaurants" minimum:"0" maximum:"500"`
		Customers     int        `json:"customers" minimum:"0" maximum:"500"`
		Near          *NearPoint `json:"near,omitempty"`
		RiderCapacity *int       `json:"rider_capacity,omitempty"`
		_             struct{}   `additionalProperties:"true"`
	}
}

type RiderActor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type SimpleActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type ActorsOutput struct {
	Body struct {
		Riders      []RiderActor  `json:"riders"`
		Restaurants []SimpleActor `json:"restaurants"`
		Customers   []SimpleActor `json:"customers"`
	}
}

func (s *Service) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "eval-create-actors",
		Method:      http.MethodPost,
		Path:        "/api/eval/actors",
		Summary:     "Create test riders, restaurants, and customers (requires ENABLE_EVAL_HOOKS=true)",
		Tags:        []string{"Eval"},
	}, s.CreateActors)
}

func (s *Service) CreateActors(ctx context.Context, input *ActorsInput) (*ActorsOutput, error) {
	if !s.enabled {
		return nil, apierr.NotFound("eval hooks are disabled")
	}

	b := input.Body
	if b.Riders < 0 || b.Riders > maxActorsPerKind ||
		b.Restaurants < 0 || b.Restaurants > maxActorsPerKind ||
		b.Customers < 0 || b.Customers > maxActorsPerKind {
		return nil, apierr.BadRequest("actor counts must be between 0 and 500")
	}

	capacity := 2
	if b.RiderCapacity != nil {
		if *b.RiderCapacity <= 0 || *b.RiderCapacity > 100 {
			return nil, apierr.BadRequest("rider_capacity must be between 1 and 100")
		}
		capacity = *b.RiderCapacity
	}

	var lat, lng float64
	if b.Restaurants > 0 && b.Near == nil {
		return nil, apierr.InvalidCoordinates("near.lat and near.lng are required when creating restaurants")
	}
	if b.Near != nil {
		if b.Near.Lat == nil || b.Near.Lng == nil || !validCoords(*b.Near.Lat, *b.Near.Lng) {
			return nil, apierr.InvalidCoordinates("near.lat must be in [-90,90] and near.lng in [-180,180]")
		}
		lat, lng = *b.Near.Lat, *b.Near.Lng
	}

	riders := make([]RiderActor, 0, b.Riders)
	restaurants := make([]SimpleActor, 0, b.Restaurants)
	customers := make([]SimpleActor, 0, b.Customers)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, apierr.Internal("failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Riders intentionally start offline (nothing written to Redis until their first location ping).
	for i := 0; i < b.Riders; i++ {
		uid := uuid.New()
		rid := uuid.New()
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			uid, auth.RoleRider, fmt.Sprintf("eval-rider-%d", i+1),
		); err != nil {
			return nil, apierr.Internal("failed to create rider user")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id, user_id, capacity, active_count) VALUES ($1, $2, $3, 0)`,
			rid, uid, capacity,
		); err != nil {
			return nil, apierr.Internal("failed to create rider")
		}
		tok, err := s.tokens.Sign(auth.Claims{UserID: uid, Role: auth.RoleRider, RiderID: &rid})
		if err != nil {
			return nil, apierr.Internal("failed to sign rider token")
		}
		riders = append(riders, RiderActor{ID: rid.String(), Token: tok, Capacity: capacity})
	}

	for i := 0; i < b.Restaurants; i++ {
		uid := uuid.New()
		restID := uuid.New()
		name := fmt.Sprintf("eval-restaurant-%d", i+1)
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			uid, auth.RoleRestaurant, name,
		); err != nil {
			return nil, apierr.Internal("failed to create restaurant user")
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO restaurants (id, owner_id, name, lat, lng) VALUES ($1, $2, $3, $4, $5)`,
			restID, uid, name, lat, lng,
		); err != nil {
			return nil, apierr.Internal("failed to create restaurant")
		}
		tok, err := s.tokens.Sign(auth.Claims{UserID: uid, Role: auth.RoleRestaurant, RestaurantID: &restID})
		if err != nil {
			return nil, apierr.Internal("failed to sign restaurant token")
		}
		restaurants = append(restaurants, SimpleActor{ID: restID.String(), Token: tok})
	}

	for i := 0; i < b.Customers; i++ {
		uid := uuid.New()
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id, role, name) VALUES ($1, $2, $3)`,
			uid, auth.RoleCustomer, fmt.Sprintf("eval-customer-%d", i+1),
		); err != nil {
			return nil, apierr.Internal("failed to create customer")
		}
		tok, err := s.tokens.Sign(auth.Claims{UserID: uid, Role: auth.RoleCustomer})
		if err != nil {
			return nil, apierr.Internal("failed to sign customer token")
		}
		customers = append(customers, SimpleActor{ID: uid.String(), Token: tok})
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, apierr.Internal("failed to commit eval actors")
	}

	out := &ActorsOutput{}
	out.Body.Riders = riders
	out.Body.Restaurants = restaurants
	out.Body.Customers = customers
	return out, nil
}

func validCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}
