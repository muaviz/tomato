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
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func TestPhase8StatsAndRateLimit(t *testing.T) {
	ts, _, _, rdb := setupDispatchTestEnv(t)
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
		_ = rdb.ZRem(bg, locations.KeyRidersGeo, rider.ID).Err()
		_ = rdb.Del(bg, locations.OnlineKey(rider.ID), locations.PosKey(rider.ID)).Err()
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
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
	}
	pool, err := db.Open(bg, dsn)
	if err != nil {
		t.Fatalf("open pg: %v", err)
	}
	defer pool.Close()
	deadRDB := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, ReadTimeout: 100 * time.Millisecond, MaxRetries: 0})
	defer func() { _ = deadRDB.Close() }()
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
