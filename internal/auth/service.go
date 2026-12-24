package auth

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"golang.org/x/crypto/bcrypt"
)

const bcryptCost = 10

type Service struct {
	pool   *pgxpool.Pool
	tokens *TokenManager
}

func NewService(pool *pgxpool.Pool, tokens *TokenManager) *Service {
	return &Service{pool: pool, tokens: tokens}
}

func (s *Service) AuthenticateHeader(authHeader string) (Claims, error) {
	raw, ok := ExtractBearer(authHeader)
	if !ok {
		return Claims{}, apierr.Unauthorized("missing or malformed Authorization Bearer header")
	}
	c, err := s.tokens.Parse(raw)
	if err != nil {
		return Claims{}, apierr.Unauthorized("invalid or expired token")
	}
	return c, nil
}

type RegisterInput struct {
	Body struct {
		Email    string   `json:"email" minLength:"3" maxLength:"255" format:"email"`
		Password string   `json:"password" minLength:"8" maxLength:"72"`
		Role     string   `json:"role" doc:"One of: customer, restaurant, rider (admin cannot self-register)"`
		Name     string   `json:"name,omitempty" maxLength:"200"`
		Capacity *int     `json:"capacity,omitempty" doc:"Rider capacity (1..100, defaults to 2)"`
		Lat      *float64 `json:"lat,omitempty" doc:"Restaurant latitude (-90..90)"`
		Lng      *float64 `json:"lng,omitempty" doc:"Restaurant longitude (-180..180)"`
	}
}

type LoginInput struct {
	Body struct {
		Email    string `json:"email" minLength:"3" maxLength:"255"`
		Password string `json:"password" minLength:"1" maxLength:"72"`
	}
}

type AuthResponseBody struct {
	Token        string `json:"token"`
	UserID       string `json:"user_id"`
	Role         string `json:"role"`
	RiderID      string `json:"rider_id,omitempty"`
	RestaurantID string `json:"restaurant_id,omitempty"`
}

type AuthOutput struct {
	Status int
	Body   AuthResponseBody
}

func (s *Service) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID:   "auth-register",
		Method:        http.MethodPost,
		Path:          "/api/auth/register",
		Summary:       "Register a customer, restaurant, or rider account",
		Tags:          []string{"Auth"},
		DefaultStatus: http.StatusCreated,
	}, s.Register)

	huma.Register(api, huma.Operation{
		OperationID: "auth-login",
		Method:      http.MethodPost,
		Path:        "/api/auth/login",
		Summary:     "Log in with email and password",
		Tags:        []string{"Auth"},
	}, s.Login)
}

func (s *Service) Register(ctx context.Context, input *RegisterInput) (*AuthOutput, error) {
	email := strings.ToLower(strings.TrimSpace(input.Body.Email))
	role := strings.TrimSpace(input.Body.Role)
	name := strings.TrimSpace(input.Body.Name)

	switch role {
	case RoleCustomer, RoleRestaurant, RoleRider:
	default:
		return nil, apierr.BadRequest("role must be one of: customer, restaurant, rider")
	}

	capacity := 2
	if role == RoleRider && input.Body.Capacity != nil {
		if *input.Body.Capacity <= 0 || *input.Body.Capacity > 100 {
			return nil, apierr.BadRequest("capacity must be between 1 and 100")
		}
		capacity = *input.Body.Capacity
	}
	if role == RoleRestaurant {
		if input.Body.Lat == nil || input.Body.Lng == nil || !validCoords(*input.Body.Lat, *input.Body.Lng) {
			return nil, apierr.InvalidCoordinates("restaurant registration requires valid lat (-90..90) and lng (-180..180)")
		}
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(input.Body.Password), bcryptCost)
	if err != nil {
		return nil, apierr.Internal("failed to hash password")
	}

	userID := uuid.New()
	claims := Claims{UserID: userID, Role: role}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, apierr.Internal("failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`INSERT INTO users (id, email, password_hash, role, name) VALUES ($1, $2, $3, $4, $5)`,
		userID, email, string(hash), role, name,
	); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, apierr.Conflict("email is already registered")
		}
		return nil, apierr.Internal("failed to create user")
	}

	resp := AuthResponseBody{UserID: userID.String(), Role: role}
	if role == RoleRider {
		rid := uuid.New()
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id, user_id, capacity, active_count) VALUES ($1, $2, $3, 0)`,
			rid, userID, capacity,
		); err != nil {
			return nil, apierr.Internal("failed to create rider")
		}
		claims.RiderID = &rid
		resp.RiderID = rid.String()
	} else if role == RoleRestaurant {
		restID := uuid.New()
		if name == "" {
			name = "Restaurant"
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO restaurants (id, owner_id, name, lat, lng) VALUES ($1, $2, $3, $4, $5)`,
			restID, userID, name, *input.Body.Lat, *input.Body.Lng,
		); err != nil {
			return nil, apierr.Internal("failed to create restaurant")
		}
		claims.RestaurantID = &restID
		resp.RestaurantID = restID.String()
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, apierr.Internal("failed to commit user")
	}

	tok, err := s.tokens.Sign(claims)
	if err != nil {
		return nil, apierr.Internal("failed to issue token")
	}
	resp.Token = tok
	return &AuthOutput{Status: http.StatusCreated, Body: resp}, nil
}

func (s *Service) Login(ctx context.Context, input *LoginInput) (*AuthOutput, error) {
	email := strings.ToLower(strings.TrimSpace(input.Body.Email))
	var (
		userID   uuid.UUID
		role     string
		hashPtr  *string
		riderID  *uuid.UUID
		restID   *uuid.UUID
	)
	err := s.pool.QueryRow(ctx, `
		SELECT u.id, u.role, u.password_hash, r.id, rest.id
		FROM users u
		LEFT JOIN riders r ON r.user_id = u.id
		LEFT JOIN restaurants rest ON rest.owner_id = u.id
		WHERE u.email = $1
		ORDER BY rest.created_at ASC
		LIMIT 1
	`, email).Scan(&userID, &role, &hashPtr, &riderID, &restID)
	if errors.Is(err, pgx.ErrNoRows) || hashPtr == nil {
		return nil, apierr.Unauthorized("invalid email or password")
	}
	if err != nil {
		return nil, apierr.Internal("failed to load user")
	}
	if err := bcrypt.CompareHashAndPassword([]byte(*hashPtr), []byte(input.Body.Password)); err != nil {
		return nil, apierr.Unauthorized("invalid email or password")
	}

	claims := Claims{UserID: userID, Role: role, RiderID: riderID, RestaurantID: restID}
	tok, err := s.tokens.Sign(claims)
	if err != nil {
		return nil, apierr.Internal("failed to issue token")
	}
	resp := AuthResponseBody{
		Token:  tok,
		UserID: userID.String(),
		Role:   role,
	}
	if riderID != nil {
		resp.RiderID = riderID.String()
	}
	if restID != nil {
		resp.RestaurantID = restID.String()
	}
	return &AuthOutput{Status: http.StatusOK, Body: resp}, nil
}

func validCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}
