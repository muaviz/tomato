package server_test

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func TestPhase8StatsAndRateLimit(t *testing.T) {
	ts, _, pool, rdb := setupDispatchTestEnv(t)
	bg := context.Background()

	// GET /api/stats returns valid surge JSON.
	statsResp := doJSON(t, http.MethodGet, ts.URL+"/api/stats", "")
	defer statsResp.Body.Close()
	if statsResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(statsResp.Body)
		t.Fatalf("/api/stats = %d body=%s", statsResp.StatusCode, b)
	}
	var st struct {
		ReadyUnassigned int     `json:"ready_unassigned"`
		ActiveRiders    int     `json:"active_riders"`
		SurgeRatio      float64 `json:"surge_ratio"`
		SurgeMultiplier float64 `json:"surge_multiplier"`
	}
	if err := json.NewDecoder(statsResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if st.SurgeMultiplier < 1.0 || st.SurgeMultiplier > 2.5 {
		t.Fatalf("invalid surge multiplier: %+v", st)
	}

	// Eval actors & /healthz are exempt from rate limiting.
	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":0,"customers":1,"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders    []struct{ ID, Token string } `json:"riders"`
		Customers []struct{ ID, Token string } `json:"customers"`
	}
	_ = json.NewDecoder(evResp.Body).Decode(&ev)
	rider, cust := ev.Riders[0], ev.Customers[0]
	t.Cleanup(func() {
		c := context.Background()
		_ = rdb.ZRem(c, locations.KeyRidersGeo, rider.ID).Err()
		_ = rdb.Del(c, locations.OnlineKey(rider.ID), locations.PosKey(rider.ID)).Err()
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, rider.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	// Customer hitting /api/support/ask > 20 RPM must receive 429 RATE_LIMITED with Retry-After.
	var got429 bool
	for i := 0; i < 22; i++ {
		resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/support/ask", cust.Token, "", `{"question":"where is my order?"}`)
		if resp.StatusCode == http.StatusTooManyRequests {
			if resp.Header.Get("Retry-After") == "" {
				resp.Body.Close()
				t.Fatalf("expected Retry-After header on 429")
			}
			assertErrorEnvelope(t, resp, http.StatusTooManyRequests, "RATE_LIMITED")
			resp.Body.Close()
			got429 = true
			break
		}
		resp.Body.Close()
	}
	if !got429 {
		t.Fatalf("expected 429 RATE_LIMITED after exceeding 20 RPM on /api/support/ask")
	}

	// Rider sending 15 location pings (well over 12 pings/min at 5s cadence, under 60 RPM) never hits 429.
	for i := 0; i < 15; i++ {
		resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rider.ID+"/location", rider.Token, "",
			`{"lat":12.9716,"lng":77.5946}`)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("rider ping %d failed with %d (should not be rate-limited)", i, resp.StatusCode)
		}
	}

	// Admin proxying >60 location pings is exempt from the per-rider location bucket.
	adminTok, err := auth.NewTokenManager(strings.Repeat("test-jwt-secret-", 3), config.Defaults().JWTTTL).Sign(auth.Claims{UserID: uuid.New(), Role: auth.RoleAdmin})
	if err != nil {
		t.Fatalf("sign admin token: %v", err)
	}
	for i := 0; i < 62; i++ {
		resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rider.ID+"/location", adminTok, "",
			`{"lat":12.9716,"lng":77.5946}`)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("admin ping %d failed with %d (should not be rate-limited)", i, resp.StatusCode)
		}
	}

	// Clean up rate-limit keys created by this test.
	win := time.Now().Unix() / 60
	_ = rdb.Del(bg, fmt.Sprintf("rl:support:%s:%d", cust.ID, win), fmt.Sprintf("rl:location:%s:%d", rider.ID, win)).Err()

	// Fail-open when Redis is unreachable: verify server still serves requests without panicking or returning 429.
	deadRDB := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, ReadTimeout: 100 * time.Millisecond, MaxRetries: 0})
	defer func() { _ = deadRDB.Close() }()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
	}
	cfg := config.Defaults()
	cfg.DatabaseURL = dsn
	cfg.RedisURL = "redis://127.0.0.1:1/0"
	cfg.JWTSecret = strings.Repeat("test-jwt-secret-", 3)
	cfg.PaymentWebhookSecret = "test-webhook-secret"
	cfg.EnableEvalHooks = true
	srv := server.New(cfg, pool, deadRDB, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	tsDead := httptest.NewServer(srv.Router)
	defer tsDead.Close()

	// Support ask with no orders should still succeed (fail-open rate limiter).
	fo := doAuthJSON(t, http.MethodPost, tsDead.URL+"/api/support/ask", cust.Token, "", `{"question":"where?"}`)
	defer fo.Body.Close()
	if fo.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(fo.Body)
		t.Fatalf("expected fail-open 200, got %d body=%s", fo.StatusCode, b)
	}

	// /api/stats with Redis unreachable (OnlineCount error) must return cold-cache multiplier 1.0 (not 0 or 2.5).
	deadStats := doJSON(t, http.MethodGet, tsDead.URL+"/api/stats", "")
	defer deadStats.Body.Close()
	if deadStats.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(deadStats.Body)
		t.Fatalf("dead-redis /api/stats = %d body=%s", deadStats.StatusCode, b)
	}
	var dst struct {
		SurgeMultiplier float64 `json:"surge_multiplier"`
	}
	if err := json.NewDecoder(deadStats.Body).Decode(&dst); err != nil {
		t.Fatalf("decode dead stats: %v", err)
	}
	if dst.SurgeMultiplier != 1.0 {
		t.Fatalf("expected cold-cache surge_multiplier=1.0 on Redis error, got %+v", dst)
	}
}

func TestPhase8BatchingIntegration(t *testing.T) {
	ts, srv, pool, rdb := setupDispatchTestEnv(t)
	const whSecret = "test-webhook-secret"
	bg := context.Background()
	_ = rdb.Del(bg, locations.KeyRidersGeo).Err()

	// Create 1 rider (cap 2), 2 restaurants (near each other & far), 1 customer.
	ev1Resp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer ev1Resp.Body.Close()
	var ev1 struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	_ = json.NewDecoder(ev1Resp.Body).Decode(&ev1)
	r1, restNear, cust := ev1.Riders[0], ev1.Restaurants[0], ev1.Customers[0]

	ev2Resp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":0,"restaurants":1,"customers":0,"near":{"lat":13.0200,"lng":77.6400}}`)
	defer ev2Resp.Body.Close()
	var ev2 struct {
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
	}
	_ = json.NewDecoder(ev2Resp.Body).Decode(&ev2)
	restFar := ev2.Restaurants[0]

	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM payment_events WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_ = rdb.ZRem(c, locations.KeyRidersGeo, r1.ID).Err()
		_ = rdb.Del(c, locations.OnlineKey(r1.ID), locations.PosKey(r1.ID), locations.ActiveOrdersKey(r1.ID)).Err()
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r1.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, restNear.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, restFar.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	// Rider pings online near restNear.
	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9718,"lng":77.5948}`)
	p1.Body.Close()

	// Accept Order 1 from restNear -> rider now has active_count = 1.
	order1 := createReadyOrder(t, ts.URL, whSecret, cust.Token, restNear.Token, restNear.ID, "b-o1", "100")
	off1, got1 := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	if got1 != order1 {
		t.Fatalf("expected order1 %s, got %s", order1, got1)
	}
	acc1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+off1+"/accept", r1.Token, "", "")
	acc1.Body.Close()

	// Order 2 from restFar (>1.5km pickup distance) must NOT be batched onto busy rider r1 immediately.
	orderFar := createReadyOrder(t, ts.URL, whSecret, cust.Token, restFar.Token, restFar.ID, "b-far", "100")
	time.Sleep(400 * time.Millisecond)
	chkFar := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r1.ID+"/offers", r1.Token, "", "")
	defer chkFar.Body.Close()
	if fb, _ := io.ReadAll(chkFar.Body); !strings.Contains(string(fb), `"offers":[]`) {
		t.Fatalf("far order must not batch onto busy rider, got %s", fb)
	}

	// Order 3 from restNear (0km pickup distance, same dropoff) MUST batch onto r1.
	orderNear := createReadyOrder(t, ts.URL, whSecret, cust.Token, restNear.Token, restNear.ID, "b-near", "100")
	_, gotNear := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	if gotNear != orderNear {
		t.Fatalf("expected nearby order %s batched onto r1, got %s", orderNear, gotNear)
	}

	// Anti-starvation fallback: after 2s in READY with no idle/batchable rider, orderFar must still be offered to r1.
	if _, err := pool.Exec(bg, `UPDATE orders SET ready_at = NOW() - interval '4 seconds' WHERE id = $1`, orderFar); err != nil {
		t.Fatalf("backdate orderFar: %v", err)
	}
	if _, err := pool.Exec(bg, `UPDATE dispatch_jobs SET next_attempt_at = NOW(), locked_until = NULL WHERE order_id = $1`, orderFar); err != nil {
		t.Fatalf("wake orderFar job: %v", err)
	}
	srv.Dispatch.WakeWorkers()
	var gotFar bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !gotFar {
		resp := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r1.ID+"/offers", r1.Token, "", "")
		var body struct {
			Offers []struct {
				OrderID string `json:"order_id"`
			} `json:"offers"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		for _, off := range body.Offers {
			if off.OrderID == orderFar {
				gotFar = true
				break
			}
		}
		if !gotFar {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !gotFar {
		t.Fatalf("expected far order %s to fall back onto busy cap=2 rider after 2s", orderFar)
	}
}

func TestPhase8UnbatchedFallbackPrefersDistantIdleRider(t *testing.T) {
	ts, _, pool, rdb := setupDispatchTestEnv(t)
	const whSecret = "test-webhook-secret"
	bg := context.Background()
	_ = rdb.Del(bg, locations.KeyRidersGeo).Err()

	// restA at city center; restFar ~7.3 km northeast (>1.5 km batch pickup limit).
	ev1Resp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer ev1Resp.Body.Close()
	var ev1 struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	_ = json.NewDecoder(ev1Resp.Body).Decode(&ev1)
	rBusy, rIdle := ev1.Riders[0], ev1.Riders[1]
	restA, cust := ev1.Restaurants[0], ev1.Customers[0]

	ev2Resp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":0,"restaurants":1,"customers":0,"near":{"lat":13.0200,"lng":77.6400}}`)
	defer ev2Resp.Body.Close()
	var ev2 struct {
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
	}
	_ = json.NewDecoder(ev2Resp.Body).Decode(&ev2)
	restFar := ev2.Restaurants[0]

	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM payment_events WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		for _, r := range ev1.Riders {
			_ = rdb.ZRem(c, locations.KeyRidersGeo, r.ID).Err()
			_ = rdb.Del(c, locations.OnlineKey(r.ID), locations.PosKey(r.ID), locations.ActiveOrdersKey(r.ID)).Err()
			_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r.ID)
		}
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, restA.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, restFar.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	// Only rBusy is online initially; give rBusy an order from restA and move it near restFar (~0.2 km, stage 0).
	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rBusy.ID+"/location", rBusy.Token, "", `{"lat":12.9718,"lng":77.5948}`)
	p1.Body.Close()
	o1 := createReadyOrder(t, ts.URL, whSecret, cust.Token, restA.Token, restA.ID, "fb-o1", "100")
	off1, got1 := waitForOffer(t, ts.URL, rBusy.ID, rBusy.Token, 5*time.Second)
	if got1 != o1 {
		t.Fatalf("expected o1 %s, got %s", o1, got1)
	}
	acc1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rBusy.ID+"/offers/"+off1+"/accept", rBusy.Token, "", "")
	acc1.Body.Close()
	// Move rBusy right beside restFar (0.2 km, stage 0). Existing order stays READY anchored at restA (>7 km away).
	pBusyNearFar := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rBusy.ID+"/location", rBusy.Token, "", `{"lat":13.0215,"lng":77.6410}`)
	pBusyNearFar.Body.Close()
	// Bring rIdle online ~13 km south of restFar (stage 2, and > unbatchedPenKM=10.0 from prior attempt).
	pIdle := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rIdle.ID+"/location", rIdle.Token, "", `{"lat":12.9050,"lng":77.6400}`)
	pIdle.Body.Close()

	// Insert orderFar already aged 5s in READY with a dispatch job ready NOW.
	orderFar := uuid.New()
	if _, err := pool.Exec(bg, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, ready_at)
		VALUES ($1, $2, $3, 'READY', 100.00, 13.0200, 77.6400, 13.0300, 77.6500, NOW() - interval '5 seconds')
	`, orderFar, cust.ID, restFar.ID); err != nil {
		t.Fatalf("insert aged orderFar: %v", err)
	}
	if _, err := pool.Exec(bg, `
		INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
		VALUES ($1, NOW(), NULL, NOW())
	`, orderFar); err != nil {
		t.Fatalf("insert dispatch job: %v", err)
	}

	_, offeredToIdle := waitForOffer(t, ts.URL, rIdle.ID, rIdle.Token, 5*time.Second)
	if offeredToIdle != orderFar.String() {
		t.Fatalf("expected aged orderFar %s offered to distant idle rider, got %s", orderFar, offeredToIdle)
	}
}
