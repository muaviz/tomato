package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func setupTestEnv(t *testing.T, evalEnabled bool) (*httptest.Server, *pgxpool.Pool, *redis.Client) {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
	}
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := db.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}

	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		pool.Close()
		t.Fatalf("parse redis url: %v", err)
	}
	rdb := redis.NewClient(opt)
	if err := rdb.Ping(ctx).Err(); err != nil {
		pool.Close()
		_ = rdb.Close()
		t.Fatalf("ping redis: %v", err)
	}

	cfg := config.Defaults()
	cfg.DatabaseURL = dsn
	cfg.RedisURL = redisURL
	cfg.JWTSecret = strings.Repeat("test-jwt-secret-", 3)
	cfg.PaymentWebhookSecret = "test-webhook-secret"
	cfg.EnableEvalHooks = evalEnabled

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv := server.New(cfg, pool, rdb, logger)
	ts := httptest.NewServer(srv.Router)

	t.Cleanup(func() {
		ts.Close()
		_ = rdb.Close()
		pool.Close()
	})
	return ts, pool, rdb
}

func assertErrorEnvelope(t *testing.T, resp *http.Response, wantStatus int, wantCode string) {
	t.Helper()
	if resp.StatusCode != wantStatus {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want %d; body = %s", resp.StatusCode, wantStatus, b)
	}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Error.Code != wantCode || env.Error.Message == "" {
		t.Fatalf("got error=%+v, want code=%s with non-empty message", env.Error, wantCode)
	}
}

func doJSON(t *testing.T, method, url, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	return resp
}

func TestPhase1HealthDocsAndErrors(t *testing.T) {
	ts, pool, _ := setupTestEnv(t, false)

	// Concurrent Migrate must succeed cleanly via pg_advisory_xact_lock.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- db.Migrate(context.Background(), pool)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent migrate error: %v", err)
		}
	}

	resp := doJSON(t, http.MethodGet, ts.URL+"/healthz", "")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Request-ID") == "" {
		t.Fatalf("/healthz = %d X-Request-ID=%q", resp.StatusCode, resp.Header.Get("X-Request-ID"))
	}

	resp2 := doJSON(t, http.MethodGet, ts.URL+"/readyz", "")
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("/readyz = %d", resp2.StatusCode)
	}

	docs := doJSON(t, http.MethodGet, ts.URL+"/docs", "")
	defer docs.Body.Close()
	if docs.StatusCode != http.StatusOK {
		t.Fatalf("/docs = %d", docs.StatusCode)
	}

	specResp := doJSON(t, http.MethodGet, ts.URL+"/openapi.json", "")
	defer specResp.Body.Close()
	specBytes, _ := io.ReadAll(specResp.Body)
	if specResp.StatusCode != http.StatusOK || !bytes.Contains(specBytes, []byte("bearerAuth")) || !bytes.Contains(specBytes, []byte("/api/eval/actors")) {
		t.Fatalf("/openapi.json missing expected content (status=%d)", specResp.StatusCode)
	}

	// Consistent error envelope on 404, 405, and disabled eval hook.
	r404 := doJSON(t, http.MethodGet, ts.URL+"/does-not-exist", "")
	defer r404.Body.Close()
	assertErrorEnvelope(t, r404, http.StatusNotFound, "NOT_FOUND")

	r405 := doJSON(t, http.MethodDelete, ts.URL+"/api/auth/login", "")
	defer r405.Body.Close()
	assertErrorEnvelope(t, r405, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")

	rEval := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", `{"riders":1,"restaurants":0,"customers":0}`)
	defer rEval.Body.Close()
	assertErrorEnvelope(t, rEval, http.StatusNotFound, "NOT_FOUND")

	oversized := `{"email":"` + strings.Repeat("a", 1<<20) + `","password":"x"}`
	r413 := doJSON(t, http.MethodPost, ts.URL+"/api/auth/login", oversized)
	defer r413.Body.Close()
	assertErrorEnvelope(t, r413, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")

	rOrd413 := doJSON(t, http.MethodPost, ts.URL+"/api/orders", oversized)
	defer rOrd413.Body.Close()
	assertErrorEnvelope(t, rOrd413, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")

	rWH413 := postWebhook(t, ts.URL+"/api/payments/webhook", "", oversized)
	defer rWH413.Body.Close()
	assertErrorEnvelope(t, rWH413, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
}

func TestPhase1AuthAndEvalActors(t *testing.T) {
	ts, pool, rdb := setupTestEnv(t, true)
	ctx := context.Background()

	// Admin self-registration must be rejected.
	rAdmin := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"admin-attempt-`+time.Now().Format("150405.000000")+`@test.local","password":"password123","role":"admin"}`)
	defer rAdmin.Body.Close()
	assertErrorEnvelope(t, rAdmin, http.StatusBadRequest, "BAD_REQUEST")

	// Multibyte password exceeding bcrypt's 72-byte limit (20 runes = 80 bytes) must return 400, not 500.
	rLongPW := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"longpw-`+time.Now().Format("150405.000000")+`@test.local","password":"`+strings.Repeat("😀", 20)+`","role":"customer"}`)
	defer rLongPW.Body.Close()
	assertErrorEnvelope(t, rLongPW, http.StatusBadRequest, "BAD_REQUEST")

	// Unknown field on register must be rejected (mass-assignment protection).
	rUnknown := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"u@test.local","password":"password123","role":"customer","is_admin":true}`)
	defer rUnknown.Body.Close()
	assertErrorEnvelope(t, rUnknown, http.StatusUnprocessableEntity, "VALIDATION_ERROR")

	// Register + duplicate email + login + wrong password.
	email := "cust-" + time.Now().Format("20060102150405.000000000") + "@test.local"
	regResp := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"`+email+`","password":"password123","role":"customer","name":"Alice"}`)
	defer regResp.Body.Close()
	if regResp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(regResp.Body)
		t.Fatalf("register = %d, body=%s", regResp.StatusCode, b)
	}
	var regBody struct {
		Token  string `json:"token"`
		UserID string `json:"user_id"`
		Role   string `json:"role"`
	}
	if err := json.NewDecoder(regResp.Body).Decode(&regBody); err != nil {
		t.Fatalf("decode register: %v", err)
	}
	if regBody.Token == "" || regBody.Role != "customer" {
		t.Fatalf("unexpected register body: %+v", regBody)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, regBody.UserID)
	})

	dupResp := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"`+email+`","password":"password123","role":"customer"}`)
	defer dupResp.Body.Close()
	assertErrorEnvelope(t, dupResp, http.StatusConflict, "CONFLICT")

	badLogin := doJSON(t, http.MethodPost, ts.URL+"/api/auth/login",
		`{"email":"`+email+`","password":"wrongpassword"}`)
	defer badLogin.Body.Close()
	assertErrorEnvelope(t, badLogin, http.StatusUnauthorized, "UNAUTHORIZED")

	okLogin := doJSON(t, http.MethodPost, ts.URL+"/api/auth/login",
		`{"email":"`+email+`","password":"password123"}`)
	defer okLogin.Body.Close()
	if okLogin.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(okLogin.Body)
		t.Fatalf("login = %d, body=%s", okLogin.StatusCode, b)
	}

	// Eval actors: explicit capacity 0 rejected.
	badCap := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":0,"customers":0,"rider_capacity":0}`)
	defer badCap.Body.Close()
	assertErrorEnvelope(t, badCap, http.StatusBadRequest, "BAD_REQUEST")

	// Eval actors: extra field allowed, empty slices serialize as [] (not null), riders start offline.
	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":3,"meta":"ok"}`)
	defer evResp.Body.Close()
	evBytes, _ := io.ReadAll(evResp.Body)
	if evResp.StatusCode != http.StatusOK {
		t.Fatalf("eval/actors = %d, body=%s", evResp.StatusCode, evBytes)
	}
	var ev struct {
		Riders []struct {
			ID       string `json:"id"`
			Token    string `json:"token"`
			Capacity int    `json:"capacity"`
		} `json:"riders"`
		Restaurants []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"restaurants"`
		Customers []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"customers"`
	}
	if err := json.Unmarshal(evBytes, &ev); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	if len(ev.Riders) != 2 || len(ev.Restaurants) != 1 || len(ev.Customers) != 1 {
		t.Fatalf("unexpected counts: %s", evBytes)
	}
	for _, r := range ev.Riders {
		if r.Capacity != 3 || r.Token == "" {
			t.Fatalf("unexpected rider: %+v", r)
		}
		exists, _ := rdb.Exists(ctx, "rider:online:"+r.ID).Result()
		if exists != 0 {
			t.Fatalf("eval rider %s should start offline", r.ID)
		}
		if _, err := rdb.GeoPos(ctx, "riders:geo", r.ID).Result(); err != nil {
			t.Fatalf("geopos check: %v", err)
		}
	}

	// Clean up eval actors created by this test.
	t.Cleanup(func() {
		for _, r := range ev.Riders {
			_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r.ID)
		}
		for _, rest := range ev.Restaurants {
			_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		}
		for _, c := range ev.Customers {
			_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, c.ID)
		}
	})

	// Eval actors with 0 counts must serialize [] rather than null.
	emptyEv := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":0,"restaurants":0,"customers":0}`)
	defer emptyEv.Body.Close()
	if emptyEv.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(emptyEv.Body)
		t.Fatalf("empty eval/actors = %d, body=%s", emptyEv.StatusCode, b)
	}
	var rawEv map[string]json.RawMessage
	if err := json.NewDecoder(emptyEv.Body).Decode(&rawEv); err != nil {
		t.Fatalf("decode empty eval: %v", err)
	}
	for _, k := range []string{"riders", "restaurants", "customers"} {
		if strings.TrimSpace(string(rawEv[k])) != "[]" {
			t.Fatalf("expected %s to be [], got %s", k, string(rawEv[k]))
		}
	}

	// Partial near (lat without lng) must be rejected by schema validation.
	badNear := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":0,"customers":0,"near":{"lat":12.97}}`)
	defer badNear.Body.Close()
	assertErrorEnvelope(t, badNear, http.StatusUnprocessableEntity, "VALIDATION_ERROR")

	// Rider and restaurant registration flows.
	stamp := time.Now().Format("20060102150405.000000000")
	riderReg := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"rider-`+stamp+`@test.local","password":"password123","role":"rider","capacity":4}`)
	defer riderReg.Body.Close()
	if riderReg.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(riderReg.Body)
		t.Fatalf("rider register = %d, body=%s", riderReg.StatusCode, b)
	}
	var riderBody struct {
		UserID  string `json:"user_id"`
		RiderID string `json:"rider_id"`
	}
	_ = json.NewDecoder(riderReg.Body).Decode(&riderBody)
	if riderBody.RiderID == "" {
		t.Fatalf("expected rider_id in register response")
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, riderBody.UserID)
	})

	restReg := doJSON(t, http.MethodPost, ts.URL+"/api/auth/register",
		`{"email":"rest-`+stamp+`@test.local","password":"password123","role":"restaurant","name":"Bistro","lat":12.97,"lng":77.59}`)
	defer restReg.Body.Close()
	if restReg.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(restReg.Body)
		t.Fatalf("restaurant register = %d, body=%s", restReg.StatusCode, b)
	}
	var restBody struct {
		UserID       string `json:"user_id"`
		RestaurantID string `json:"restaurant_id"`
	}
	_ = json.NewDecoder(restReg.Body).Decode(&restBody)
	if restBody.RestaurantID == "" {
		t.Fatalf("expected restaurant_id in register response")
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, restBody.UserID)
	})
}
