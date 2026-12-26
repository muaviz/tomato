package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func TestPhase3LocationsGeoTTLAndPruning(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
	}
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}

	ctx := context.Background()
	pool, err := db.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatalf("parse redis: %v", err)
	}
	rdb := redis.NewClient(opt)
	defer func() { _ = rdb.Close() }()
	_ = rdb.Del(ctx, locations.KeyRidersGeo).Err()

	// Use short 2s online TTL so we test real Redis expiry + atomic Lua stale pruning!
	cfg := config.Defaults()
	cfg.DatabaseURL = dsn
	cfg.RedisURL = redisURL
	cfg.JWTSecret = strings.Repeat("test-jwt-secret-", 3)
	cfg.PaymentWebhookSecret = "test-webhook-secret"
	cfg.EnableEvalHooks = true
	cfg.RiderOnlineTTL = 2 * time.Second

	srv := server.New(cfg, pool, rdb, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Router)
	defer ts.Close()

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":2,"restaurants":0,"customers":0,"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders []struct{ ID, Token string } `json:"riders"`
	}
	if err := json.NewDecoder(evResp.Body).Decode(&ev); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	r1, r2 := ev.Riders[0], ev.Riders[1]
	t.Cleanup(func() {
		for _, r := range ev.Riders {
			_ = rdb.ZRem(ctx, locations.KeyRidersGeo, r.ID).Err()
			_ = rdb.Del(ctx, locations.OnlineKey(r.ID), locations.PosKey(r.ID), locations.ActiveOrdersKey(r.ID)).Err()
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r.ID)
		}
	})

	// IDOR: rider 1 cannot update rider 2's location.
	idor := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r2.ID+"/location", r1.Token, "", `{"lat":12.97,"lng":77.59}`)
	defer idor.Body.Close()
	assertErrorEnvelope(t, idor, http.StatusForbidden, "FORBIDDEN")

	// Out-of-bounds lat (and Redis Web Mercator limit |lat| > 85.05112878) rejected with 400.
	oob := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":95,"lng":77.59}`)
	defer oob.Body.Close()
	assertErrorEnvelope(t, oob, http.StatusBadRequest, "INVALID_COORDINATES")

	polar := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":89,"lng":0}`)
	defer polar.Body.Close()
	assertErrorEnvelope(t, polar, http.StatusBadRequest, "INVALID_COORDINATES")

	// Admin pinging a non-existent rider UUID returns 404 (prevents phantom GEO entries).
	adminTok, err := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTTTL).Sign(auth.Claims{UserID: uuid.New(), Role: auth.RoleAdmin})
	if err != nil {
		t.Fatalf("sign admin token: %v", err)
	}
	phantom := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+uuid.NewString()+"/location", adminTok, "", `{"lat":12.97,"lng":77.59}`)
	defer phantom.Body.Close()
	assertErrorEnvelope(t, phantom, http.StatusNotFound, "NOT_FOUND")

	// Valid (0, 0) coordinates must NOT trip Go zero-value bug.
	zeroResp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":0,"lng":0,"heading":90}`)
	defer zeroResp.Body.Close()
	if zeroResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(zeroResp.Body)
		t.Fatalf("(0,0) ping = %d body=%s", zeroResp.StatusCode, b)
	}

	// Ping r1 closer to (12.9716, 77.5946) and r2 slightly farther away.
	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9720,"lng":77.5950}`)
	defer p1.Body.Close()
	p2 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r2.ID+"/location", r2.Token, "", `{"lat":12.9900,"lng":77.6100}`)
	defer p2.Body.Close()
	if p1.StatusCode != http.StatusOK || p2.StatusCode != http.StatusOK {
		t.Fatalf("pings failed: %d, %d", p1.StatusCode, p2.StatusCode)
	}

	// Verify FindNearbyOnline returns r1 before r2.
	nearby, err := srv.Locations.FindNearbyOnline(ctx, 12.9716, 77.5946, 10, 50)
	if err != nil {
		t.Fatalf("FindNearbyOnline: %v", err)
	}
	if len(nearby) < 2 || nearby[0].RiderID.String() != r1.ID || nearby[1].RiderID.String() != r2.ID {
		t.Fatalf("expected [r1, r2] nearest order, got %+v", nearby)
	}
	posMap := srv.Locations.GetRiderPositions(ctx, []uuid.UUID{uuid.MustParse(r1.ID), uuid.MustParse(r2.ID), uuid.New()})
	if len(posMap) != 2 || posMap[uuid.MustParse(r1.ID)] == nil || posMap[uuid.MustParse(r2.ID)] == nil {
		t.Fatalf("expected GetRiderPositions to return 2 live positions, got %+v", posMap)
	}

	// Verify active_orders Pub/Sub event fires on location ping.
	orderID := uuid.New()
	r1UUID := uuid.MustParse(r1.ID)
	srv.Locations.AddActiveOrder(ctx, r1UUID, orderID)
	sub := rdb.Subscribe(ctx, locations.OrderChannel(orderID.String()))
	defer func() { _ = sub.Close() }()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatalf("subscribe receive: %v", err)
	}
	pSub := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9725,"lng":77.5955}`)
	defer pSub.Body.Close()
	msgCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	msg, err := sub.ReceiveMessage(msgCtx)
	if err != nil {
		t.Fatalf("expected location_update pubsub message: %v", err)
	}
	if !strings.Contains(msg.Payload, `"type":"location_update"`) {
		t.Fatalf("unexpected pubsub payload: %s", msg.Payload)
	}

	// Wait for 2s TTL to expire; both riders must be treated offline and atomically pruned from riders:geo!
	time.Sleep(2200 * time.Millisecond)
	after, err := srv.Locations.FindNearbyOnline(ctx, 12.9716, 77.5946, 10, 50)
	if err != nil {
		t.Fatalf("FindNearbyOnline after expiry: %v", err)
	}
	for _, nr := range after {
		if nr.RiderID.String() == r1.ID || nr.RiderID.String() == r2.ID {
			t.Fatalf("expired rider %s was still returned as online", nr.RiderID)
		}
	}
	if _, ok := srv.Locations.GetRiderPos(ctx, r1UUID); ok {
		t.Fatalf("expected rider pos hash to expire after TTL")
	}
	if score := rdb.ZScore(ctx, locations.KeyRidersGeo, r1.ID); score.Err() != redis.Nil {
		t.Fatalf("expected stale rider %s pruned from riders:geo, got err=%v", r1.ID, score.Err())
	}

	// Verify ReconcileActiveOrders rebuilds rider:active_orders:* from Postgres.
	ev2 := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":0,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946}}`)
	defer ev2.Body.Close()
	var actors2 struct {
		Restaurants []struct{ ID string } `json:"restaurants"`
		Customers   []struct{ ID string } `json:"customers"`
	}
	_ = json.NewDecoder(ev2.Body).Decode(&actors2)
	recOrderID := uuid.New()
	if _, err := pool.Exec(ctx, `
		INSERT INTO orders (id, customer_id, restaurant_id, assigned_rider_id, status, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
		VALUES ($1, $2, $3, $4, 'READY', 100.00, 12.97, 77.59, 12.98, 77.60)
	`, recOrderID, actors2.Customers[0].ID, actors2.Restaurants[0].ID, r2.ID); err != nil {
		t.Fatalf("insert active order: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM orders WHERE id = $1`, recOrderID)
		for _, rest := range actors2.Restaurants {
			_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		}
		for _, c := range actors2.Customers {
			_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, c.ID)
		}
	})
	_ = rdb.Del(ctx, locations.ActiveOrdersKey(r2.ID)).Err()
	if err := srv.Locations.ReconcileActiveOrders(ctx); err != nil {
		t.Fatalf("ReconcileActiveOrders: %v", err)
	}
	if ok, _ := rdb.SIsMember(ctx, locations.ActiveOrdersKey(r2.ID), recOrderID.String()).Result(); !ok {
		t.Fatalf("expected reconciled active order %s in redis set", recOrderID)
	}
}
