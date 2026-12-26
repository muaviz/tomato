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
			fmt.Sprintf(`{"lat":12.9716,"lng":77.5946}`))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("rider ping %d failed with %d (should not be rate-limited)", i, resp.StatusCode)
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
}

func TestPhase8BatchingIntegration(t *testing.T) {
	ts, _, pool, rdb := setupDispatchTestEnv(t)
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

	// Order 2 from restFar (>1.5km pickup distance) must NOT be batched onto busy rider r1.
	_ = createReadyOrder(t, ts.URL, whSecret, cust.Token, restFar.Token, restFar.ID, "b-far", "100")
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
}
