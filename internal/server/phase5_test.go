package server_test

import (
	"bufio"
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

	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

type sseFrame struct {
	Event string
	Data  string
}

func readSSEFrame(t *testing.T, br *bufio.Reader, timeout time.Duration) sseFrame {
	t.Helper()
	type res struct {
		f   sseFrame
		err error
	}
	ch := make(chan res, 1)
	go func() {
		var f sseFrame
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				ch <- res{err: err}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if f.Event != "" || f.Data != "" {
					ch <- res{f: f}
					return
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				if strings.Contains(line, "ping") {
					ch <- res{f: sseFrame{Event: "ping"}}
					return
				}
				continue
			}
			if strings.HasPrefix(line, "event:") {
				f.Event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") {
				f.Data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("read SSE frame: %v", r.err)
		}
		return r.f
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for SSE frame")
		return sseFrame{}
	}
}

func TestPhase5SSETrackingETAAndHeartbeat(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
	}
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}

	bg := context.Background()
	pool, err := db.Open(bg, dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	defer pool.Close()
	if err := db.Migrate(bg, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatalf("parse redis: %v", err)
	}
	rdb := redis.NewClient(opt)
	defer func() { _ = rdb.Close() }()
	_ = rdb.Del(bg, locations.KeyRidersGeo).Err()

	cfg := config.Defaults()
	cfg.DatabaseURL = dsn
	cfg.RedisURL = redisURL
	cfg.JWTSecret = strings.Repeat("test-jwt-secret-", 3)
	cfg.PaymentWebhookSecret = "test-webhook-secret"
	cfg.EnableEvalHooks = true
	cfg.DispatchIdleInterval = 200 * time.Millisecond
	cfg.DispatchActiveInterval = 150 * time.Millisecond
	cfg.SSEHeartbeat = 400 * time.Millisecond

	srv := server.New(cfg, pool, rdb, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Router)
	ctx, cancel := context.WithCancel(bg)
	srv.TrackingHub.Start(ctx)
	srv.Dispatch.Start(ctx)
	defer func() {
		cancel()
		srv.Dispatch.Wait()
		srv.TrackingHub.Close()
		ts.Close()
	}()

	// OpenAPI includes /api/orders/{id}/track.
	specResp := doJSON(t, http.MethodGet, ts.URL+"/openapi.json", "")
	defer specResp.Body.Close()
	if sb, _ := io.ReadAll(specResp.Body); !strings.Contains(string(sb), "/api/orders/{id}/track") {
		t.Fatalf("/openapi.json missing /api/orders/{id}/track")
	}

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	_ = json.NewDecoder(evResp.Body).Decode(&ev)
	r1, rest, cust1, cust2 := ev.Riders[0], ev.Restaurants[0], ev.Customers[0], ev.Customers[1]
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM payment_events WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust1.ID)
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust1.ID)
		_ = rdb.ZRem(c, locations.KeyRidersGeo, r1.ID).Err()
		_ = rdb.Del(c, locations.OnlineKey(r1.ID), locations.PosKey(r1.ID), locations.ActiveOrdersKey(r1.ID)).Err()
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r1.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id IN ($1, $2)`, cust1.ID, cust2.ID)
	})

	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9717,"lng":77.5947}`)
	p1.Body.Close()

	orderID := createReadyOrder(t, ts.URL, cfg.PaymentWebhookSecret, cust1.Token, rest.Token, rest.ID, "p5-o1", "100")

	// Auth-first JSON errors before SSE upgrade.
	noAuth := doAuthJSON(t, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track", "", "", "")
	defer noAuth.Body.Close()
	assertErrorEnvelope(t, noAuth, http.StatusUnauthorized, "UNAUTHORIZED")

	idor := doAuthJSON(t, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track", cust2.Token, "", "")
	defer idor.Body.Close()
	assertErrorEnvelope(t, idor, http.StatusForbidden, "FORBIDDEN")

	// Open SSE stream with Bearer header.
	sseCtx, sseCancel := context.WithCancel(bg)
	defer sseCancel()
	req, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+cust1.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect SSE: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE headers: status=%d ct=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	br := bufio.NewReader(resp.Body)

	// 1. Immediate snapshot.
	f1 := readSSEFrame(t, br, 2*time.Second)
	if f1.Event != "snapshot" || !strings.Contains(f1.Data, `"status":"READY"`) {
		t.Fatalf("expected READY snapshot, got %+v", f1)
	}

	// 2. Heartbeat comment arrives within ~1s (configured 400ms).
	hb := readSSEFrame(t, br, 2*time.Second)
	if hb.Event != "ping" {
		t.Fatalf("expected heartbeat ping, got %+v", hb)
	}

	// 3. Rider accepts -> live status_update with assigned_rider_id and non-null eta_minutes.
	offerID, _ := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	acc := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+offerID+"/accept", r1.Token, "", "")
	acc.Body.Close()

	var gotAssigned bool
	for i := 0; i < 6 && !gotAssigned; i++ {
		f := readSSEFrame(t, br, 3*time.Second)
		if f.Event == "status_update" && strings.Contains(f.Data, r1.ID) {
			gotAssigned = true
		}
	}
	if !gotAssigned {
		t.Fatalf("did not receive status_update for rider assignment")
	}

	// Open a second SSE client via ?access_token= query fallback to verify ref-counting when one disconnects.
	sse2Ctx, sse2Cancel := context.WithCancel(bg)
	req2, _ := http.NewRequestWithContext(sse2Ctx, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track?access_token="+cust1.Token, nil)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("connect second SSE: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second SSE status=%d", resp2.StatusCode)
	}
	br2 := bufio.NewReader(resp2.Body)
	if f := readSSEFrame(t, br2, 2*time.Second); f.Event != "snapshot" {
		t.Fatalf("expected snapshot on second SSE, got %+v", f)
	}
	sse2Cancel()
	_ = resp2.Body.Close()

	// 4. Spurious location_update from a different rider is ignored; real rider ping updates ETA.
	bogusPayload, _ := json.Marshal(locations.LocationEvent{
		Type:    "location_update",
		RiderID: "00000000-0000-0000-0000-000000000099",
		Lat:     10.0,
		Lng:     70.0,
		TS:      time.Now().UTC().Format(time.RFC3339Nano),
	})
	srv.Locations.Publish(bg, orderID, bogusPayload)

	p2 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9750,"lng":77.5980}`)
	p2.Body.Close()
	var gotLoc bool
	for i := 0; i < 6 && !gotLoc; i++ {
		f := readSSEFrame(t, br, 3*time.Second)
		if f.Event == "location_update" {
			if strings.Contains(f.Data, "00000000-0000-0000-0000-000000000099") {
				t.Fatalf("stream must ignore location_update from unassigned rider: %s", f.Data)
			}
			if strings.Contains(f.Data, `"eta_minutes":`) {
				gotLoc = true
			}
		}
	}
	if !gotLoc {
		t.Fatalf("did not receive location_update with eta_minutes")
	}

	// 5. PICKED_UP -> out-of-order/unknown status events ignored -> DELIVERED closes SSE stream cleanly.
	pu := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", r1.Token, "", `{"status":"PICKED_UP"}`)
	pu.Body.Close()
	var sawPickedUp bool
	for i := 0; i < 6 && !sawPickedUp; i++ {
		f := readSSEFrame(t, br, 3*time.Second)
		if f.Event == "status_update" && strings.Contains(f.Data, `"status":"PICKED_UP"`) {
			sawPickedUp = true
		}
	}
	if !sawPickedUp {
		t.Fatalf("did not receive PICKED_UP status_update")
	}

	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	for _, staleStatus := range []string{"READY", "BOGUS_STATUS"} {
		b, _ := json.Marshal(map[string]any{
			"type":     "status_update",
			"order_id": orderID,
			"status":   staleStatus,
			"ts":       nowTS,
		})
		srv.Locations.Publish(bg, orderID, b)
	}

	del := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", r1.Token, "", `{"status":"DELIVERED"}`)
	del.Body.Close()

	var gotDelivered bool
	for i := 0; i < 10 && !gotDelivered; i++ {
		f := readSSEFrame(t, br, 3*time.Second)
		if f.Event == "status_update" {
			if strings.Contains(f.Data, `"status":"READY"`) || strings.Contains(f.Data, `"status":"BOGUS_STATUS"`) {
				t.Fatalf("SSE must ignore regressed/unknown status_update, got %+v", f)
			}
			if strings.Contains(f.Data, `"status":"DELIVERED"`) {
				gotDelivered = true
			}
		}
	}
	if !gotDelivered {
		t.Fatalf("did not receive DELIVERED terminal status_update")
	}
	// Stream should reach EOF cleanly after terminal event.
	buf := make([]byte, 16)
	_, err = br.Read(buf)
	if err != io.EOF {
		t.Fatalf("expected EOF after DELIVERED terminal frame, got err=%v", err)
	}
}
