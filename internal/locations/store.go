package locations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/muaviz/tomato/internal/orders"
	"github.com/redis/go-redis/v9"
)

const (
	KeyRidersGeo      = "riders:geo"
	maxGeoLat         = 85.05112878 // Redis GEO Web Mercator latitude limit.
	activeOrdersTTL   = 24 * time.Hour
	stalePruneLuaCode = `if redis.call("EXISTS", KEYS[2]) == 0 then return redis.call("ZREM", KEYS[1], ARGV[1]) end return 0`
)

var stalePruneScript = redis.NewScript(stalePruneLuaCode)

type NearbyRider struct {
	RiderID    uuid.UUID
	DistanceKM float64
}

type LocationEvent struct {
	Type    string  `json:"type"`
	RiderID string  `json:"rider_id"`
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	TS      string  `json:"ts"`
}

type Store struct {
	rdb       *redis.Client
	pool      *pgxpool.Pool
	authSvc   *auth.Service
	onlineTTL time.Duration
	logger    *slog.Logger
}

func NewStore(rdb *redis.Client, pool *pgxpool.Pool, authSvc *auth.Service, onlineTTL time.Duration, logger *slog.Logger) *Store {
	return &Store{
		rdb:       rdb,
		pool:      pool,
		authSvc:   authSvc,
		onlineTTL: onlineTTL,
		logger:    logger,
	}
}

func OnlineKey(riderID string) string       { return "rider:online:" + riderID }
func PosKey(riderID string) string          { return "rider:pos:" + riderID }
func ActiveOrdersKey(riderID string) string { return "rider:active_orders:" + riderID }
func OrderChannel(orderID string) string    { return "order:" + orderID + ":events" }

type LocationInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
	Body          struct {
		Lat *float64 `json:"lat"`
		Lng *float64 `json:"lng"`
		_   struct{} `additionalProperties:"true"`
	}
}

type LocationOutput struct {
	Body struct {
		OK               bool    `json:"ok"`
		RiderID          string  `json:"rider_id"`
		Lat              float64 `json:"lat"`
		Lng              float64 `json:"lng"`
		UpdatedAt        string  `json:"updated_at"`
		OnlineTTLSeconds int     `json:"online_ttl_seconds"`
	}
}

func (s *Store) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "riders-update-location",
		Method:      http.MethodPost,
		Path:        "/api/riders/{id}/location",
		Summary:     "Ingest a rider location ping (writes to Redis GEO + 60s TTL, zero Postgres writes)",
		Tags:        []string{"Riders"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, s.UpdateLocation)
}

func (s *Store) UpdateLocation(ctx context.Context, input *LocationInput) (*LocationOutput, error) {
	claims, err := s.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	riderID, err := uuid.Parse(strings.TrimSpace(input.ID))
	if err != nil {
		return nil, apierr.BadRequest("rider id must be a valid UUID")
	}

	isAdmin := claims.Role == auth.RoleAdmin
	isMatchingRider := claims.Role == auth.RoleRider && claims.RiderID != nil && *claims.RiderID == riderID
	if !isAdmin && !isMatchingRider {
		return nil, apierr.Forbidden("you can only update your own rider location")
	}

	if input.Body.Lat == nil || input.Body.Lng == nil || !ValidCoords(*input.Body.Lat, *input.Body.Lng) {
		return nil, apierr.InvalidCoordinates("lat must be in [-85.05112878,85.05112878] and lng in [-180,180]")
	}

	// Rider JWT proves existence with zero DB hit on the 5s hot path; verify for admin to avoid phantom GEO members.
	if isAdmin {
		var exists int
		if err := s.pool.QueryRow(ctx, `SELECT 1 FROM riders WHERE id = $1`, riderID).Scan(&exists); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, apierr.NotFound("rider not found")
			}
			return nil, apierr.Internal("failed to verify rider")
		}
	}

	ts, err := s.Ping(ctx, riderID, *input.Body.Lat, *input.Body.Lng)
	if err != nil {
		return nil, apierr.Internal("failed to store rider location")
	}

	out := &LocationOutput{}
	out.Body.OK = true
	out.Body.RiderID = riderID.String()
	out.Body.Lat = *input.Body.Lat
	out.Body.Lng = *input.Body.Lng
	out.Body.UpdatedAt = ts
	out.Body.OnlineTTLSeconds = int(s.onlineTTL.Seconds())
	return out, nil
}

// Ping writes the rider's location in a single Redis pipeline (zero Postgres writes)
// and publishes slim location_update events to any active orders assigned to this rider.
func (s *Store) Ping(ctx context.Context, riderID uuid.UUID, lat, lng float64) (string, error) {
	idStr := riderID.String()
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	activeKey := ActiveOrdersKey(idStr)

	pipe := s.rdb.Pipeline()
	pipe.GeoAdd(ctx, KeyRidersGeo, &redis.GeoLocation{
		Name:      idStr,
		Longitude: lng, // Redis GEO uses (lng, lat) order.
		Latitude:  lat,
	})
	pipe.Set(ctx, OnlineKey(idStr), "1", s.onlineTTL)
	pipe.HSet(ctx, PosKey(idStr),
		"lat", strconv.FormatFloat(lat, 'f', -1, 64),
		"lng", strconv.FormatFloat(lng, 'f', -1, 64),
		"ts", ts,
	)
	pipe.Expire(ctx, PosKey(idStr), s.onlineTTL)
	activeCmd := pipe.SMembers(ctx, activeKey)
	if _, err := pipe.Exec(ctx); err != nil {
		return "", err
	}

	orderIDs := activeCmd.Val()
	if len(orderIDs) > 0 {
		payload, err := json.Marshal(LocationEvent{
			Type:    "location_update",
			RiderID: idStr,
			Lat:     lat,
			Lng:     lng,
			TS:      ts,
		})
		if err == nil {
			pubPipe := s.rdb.Pipeline()
			for _, oid := range orderIDs {
				pubPipe.Publish(ctx, OrderChannel(oid), payload)
			}
			if _, err := pubPipe.Exec(ctx); err != nil && s.logger != nil {
				s.logger.Warn("redis_publish_location_failed", "rider_id", idStr, "error", err)
			}
		}
	}
	return ts, nil
}

// FindNearbyOnline returns online riders within radiusKM ordered by distance ascending,
// and atomically prunes any stale GEO members whose presence key has expired.
func (s *Store) FindNearbyOnline(ctx context.Context, lat, lng, radiusKM float64, count int) ([]NearbyRider, error) {
	locs, err := s.rdb.GeoSearchLocation(ctx, KeyRidersGeo, &redis.GeoSearchLocationQuery{
		GeoSearchQuery: redis.GeoSearchQuery{
			Longitude:  lng,
			Latitude:   lat,
			Radius:     radiusKM,
			RadiusUnit: "km",
			Sort:       "ASC",
			Count:      count,
		},
		WithDist: true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("geosearch: %w", err)
	}
	if len(locs) == 0 {
		return make([]NearbyRider, 0), nil
	}

	keys := make([]string, len(locs))
	for i, l := range locs {
		keys[i] = OnlineKey(l.Name)
	}
	onlineVals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("mget online keys: %w", err)
	}

	results := make([]NearbyRider, 0, len(locs))
	var staleNames []string
	for i, l := range locs {
		if onlineVals[i] == nil {
			staleNames = append(staleNames, l.Name)
			continue
		}
		rid, err := uuid.Parse(l.Name)
		if err != nil {
			continue
		}
		results = append(results, NearbyRider{RiderID: rid, DistanceKM: l.Dist})
	}
	if len(staleNames) > 0 {
		// Batch atomic Lua prunes in one round-trip using Eval (not Run) because go-redis pipelines
		// do not auto-retry NOSCRIPT after a Redis restart or script-cache flush.
		pipe := s.rdb.Pipeline()
		for _, name := range staleNames {
			stalePruneScript.Eval(ctx, pipe, []string{KeyRidersGeo, OnlineKey(name)}, name)
		}
		_, _ = pipe.Exec(ctx)
	}
	return results, nil
}

func (s *Store) GetRiderPos(ctx context.Context, riderID uuid.UUID) (*orders.RiderLocationDTO, bool) {
	vals, err := s.rdb.HMGet(ctx, PosKey(riderID.String()), "lat", "lng", "ts").Result()
	if err != nil {
		return nil, false
	}
	return parseRiderPos(vals)
}

func (s *Store) GetRiderPositions(ctx context.Context, riderIDs []uuid.UUID) map[uuid.UUID]*orders.RiderLocationDTO {
	out := make(map[uuid.UUID]*orders.RiderLocationDTO, len(riderIDs))
	if len(riderIDs) == 0 {
		return out
	}
	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(riderIDs))
	for i, id := range riderIDs {
		cmds[i] = pipe.HMGet(ctx, PosKey(id.String()), "lat", "lng", "ts")
	}
	_, _ = pipe.Exec(ctx)
	for i, cmd := range cmds {
		if vals, err := cmd.Result(); err == nil {
			if pos, ok := parseRiderPos(vals); ok {
				out[riderIDs[i]] = pos
			}
		}
	}
	return out
}

func parseRiderPos(vals []any) (*orders.RiderLocationDTO, bool) {
	if len(vals) != 3 || vals[0] == nil || vals[1] == nil || vals[2] == nil {
		return nil, false
	}
	latStr, ok1 := vals[0].(string)
	lngStr, ok2 := vals[1].(string)
	tsStr, ok3 := vals[2].(string)
	if !ok1 || !ok2 || !ok3 {
		return nil, false
	}
	lat, err1 := strconv.ParseFloat(latStr, 64)
	lng, err2 := strconv.ParseFloat(lngStr, 64)
	if err1 != nil || err2 != nil {
		return nil, false
	}
	return &orders.RiderLocationDTO{Lat: lat, Lng: lng, UpdatedAt: tsStr}, true
}

func (s *Store) AddActiveOrder(ctx context.Context, riderID, orderID uuid.UUID) {
	key := ActiveOrdersKey(riderID.String())
	pipe := s.rdb.Pipeline()
	pipe.SAdd(ctx, key, orderID.String())
	pipe.Expire(ctx, key, activeOrdersTTL)
	if _, err := pipe.Exec(ctx); err != nil && s.logger != nil {
		s.logger.Warn("redis_add_active_order_failed", "rider_id", riderID, "order_id", orderID, "error", err)
	}
}

func (s *Store) RemoveActiveOrder(ctx context.Context, riderID, orderID uuid.UUID) {
	if err := s.rdb.SRem(ctx, ActiveOrdersKey(riderID.String()), orderID.String()).Err(); err != nil && s.logger != nil {
		s.logger.Warn("redis_remove_active_order_failed", "rider_id", riderID, "order_id", orderID, "error", err)
	}
}

func (s *Store) OnlineCount(ctx context.Context, riderIDs []uuid.UUID) (int, error) {
	if len(riderIDs) == 0 {
		return 0, nil
	}
	keys := make([]string, len(riderIDs))
	for i, id := range riderIDs {
		keys[i] = OnlineKey(id.String())
	}
	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0, err
	}
	count := 0
	for _, v := range vals {
		if v != nil {
			count++
		}
	}
	return count, nil
}

func (s *Store) Publish(ctx context.Context, orderID string, payload []byte) {
	if err := s.rdb.Publish(ctx, OrderChannel(orderID), payload).Err(); err != nil && s.logger != nil {
		s.logger.Warn("redis_publish_failed", "order_id", orderID, "error", err)
	}
}

// ReconcileActiveOrders rebuilds rider:active_orders:* from Postgres once at startup
// so a Redis restart does not silence live tracking for in-flight orders.
func (s *Store) ReconcileActiveOrders(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `
		SELECT assigned_rider_id, id
		FROM orders
		WHERE assigned_rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')
	`)
	if err != nil {
		return fmt.Errorf("query active orders: %w", err)
	}
	defer rows.Close()

	pipe := s.rdb.Pipeline()
	count := 0
	for rows.Next() {
		var rid, oid uuid.UUID
		if err := rows.Scan(&rid, &oid); err != nil {
			return fmt.Errorf("scan active order: %w", err)
		}
		key := ActiveOrdersKey(rid.String())
		pipe.SAdd(ctx, key, oid.String())
		pipe.Expire(ctx, key, activeOrdersTTL)
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count > 0 {
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("reconcile redis active orders: %w", err)
		}
	}
	return nil
}

func ValidCoords(lat, lng float64) bool {
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lng) || math.IsInf(lng, 0) {
		return false
	}
	return lat >= -maxGeoLat && lat <= maxGeoLat && lng >= -180 && lng <= 180
}
