package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	RoleCustomer   = "customer"
	RoleRestaurant = "restaurant"
	RoleRider      = "rider"
	RoleAdmin      = "admin"
)

type Claims struct {
	UserID       uuid.UUID
	Role         string
	RiderID      *uuid.UUID
	RestaurantID *uuid.UUID
}

type jwtClaims struct {
	Role         string `json:"role"`
	RiderID      string `json:"rider_id,omitempty"`
	RestaurantID string `json:"restaurant_id,omitempty"`
	jwt.RegisteredClaims
}

type TokenManager struct {
	secret []byte
	ttl    time.Duration
}

func NewTokenManager(secret string, ttl time.Duration) *TokenManager {
	return &TokenManager{
		secret: []byte(secret),
		ttl:    ttl,
	}
}

func (m *TokenManager) Sign(c Claims) (string, error) {
	now := time.Now().UTC()
	jc := jwtClaims{
		Role: c.Role,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   c.UserID.String(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(m.ttl)),
		},
	}
	if c.RiderID != nil {
		jc.RiderID = c.RiderID.String()
	}
	if c.RestaurantID != nil {
		jc.RestaurantID = c.RestaurantID.String()
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jc)
	return tok.SignedString(m.secret)
}

func (m *TokenManager) Parse(raw string) (Claims, error) {
	var jc jwtClaims
	tok, err := jwt.ParseWithClaims(raw, &jc, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodHS256 {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return m.secret, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}))
	if err != nil || !tok.Valid {
		return Claims{}, errors.New("invalid or expired token")
	}
	uid, err := uuid.Parse(jc.Subject)
	if err != nil {
		return Claims{}, errors.New("invalid subject claim")
	}
	if !isValidRole(jc.Role) {
		return Claims{}, errors.New("invalid role claim")
	}
	out := Claims{UserID: uid, Role: jc.Role}
	if jc.RiderID != "" {
		rid, err := uuid.Parse(jc.RiderID)
		if err != nil {
			return Claims{}, errors.New("invalid rider_id claim")
		}
		out.RiderID = &rid
	}
	if jc.RestaurantID != "" {
		restID, err := uuid.Parse(jc.RestaurantID)
		if err != nil {
			return Claims{}, errors.New("invalid restaurant_id claim")
		}
		out.RestaurantID = &restID
	}
	return out, nil
}

func ExtractBearer(authHeader string) (string, bool) {
	parts := strings.SplitN(strings.TrimSpace(authHeader), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	tok := strings.TrimSpace(parts[1])
	if tok == "" {
		return "", false
	}
	return tok, true
}

func isValidRole(role string) bool {
	switch role {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	default:
		return false
	}
}

type claimsKey struct{}

func WithClaims(ctx context.Context, c Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, c)
}

func FromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(Claims)
	return c, ok
}
