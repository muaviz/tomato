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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/dispatch"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func createReadyOrder(t *testing.T, baseURL, whSecret, custToken, restToken, restID, idemKey, total string) string {
	t.Helper()
	oResp := doAuthJSON(t, http.MethodPost, baseURL+"/api/orders", custToken, idemKey,
		fmt.Sprintf(`{"restaurant_id":"%s","dropoff":{"lat":12.98,"lng":77.60},"total":%s}`, restID, total))
	defer oResp.Body.Close()
	if oResp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(oResp.Body)
		t.Fatalf("create order = %d body=%s", oResp.StatusCode, b)
	}
	var ob struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(oResp.Body).Decode(&ob)

	rawPay := fmt.Sprintf(`{"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}`, uuid.NewString(), ob.ID, total)
	wh := postWebhook(t, baseURL+"/api/payments/webhook", signWebhook(whSecret, time.Now().Unix(), rawPay), rawPay)
	defer wh.Body.Close()
	if wh.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(wh.Body)
		t.Fatalf("pay webhook = %d body=%s", wh.StatusCode, b)
	}

	ready := doAuthJSON(t, http.MethodPost, baseURL+"/api/orders/"+ob.ID+"/status", restToken, "", `{"status":"READY"}`)
	defer ready.Body.Close()
	if ready.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(ready.Body)
		t.Fatalf("mark READY = %d body=%s", ready.StatusCode, b)
	}
	return ob.ID
}

func waitForOffer(t *testing.T, baseURL, riderID, riderToken string, timeout time.Duration) (string, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp := doAuthJSON(t, http.MethodGet, baseURL+"/api/riders/"+riderID+"/offers", riderToken, "", "")
		var body struct {
			Offers []struct {
				OfferID string `json:"offer_id"`
				OrderID string `json:"order_id"`
			} `json:"offers"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if len(body.Offers) > 0 {
			return body.Offers[0].OfferID, body.Offers[0].OrderID
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for offer for rider %s", riderID)
	return "", ""
}

func setupDispatchTestEnv(t *testing.T) (*httptest.Server, *server.Server, *pgxpool.Pool, *redis.Client) {
	t.Helper()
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
	if err := db.Migrate(bg, pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		pool.Close()
		t.Fatalf("parse redis: %v", err)
	}
	rdb := redis.NewClient(opt)
	if err := rdb.Ping(bg).Err(); err != nil {
		pool.Close()
		_ = rdb.Close()
		t.Fatalf("ping redis: %v", err)
	}

	cfg := config.Defaults()
	cfg.DatabaseURL = dsn
	cfg.RedisURL = redisURL
	cfg.JWTSecret = strings.Repeat("test-jwt-secret-", 3)
	cfg.PaymentWebhookSecret = "test-webhook-secret"
	cfg.EnableEvalHooks = true
	cfg.DispatchIdleInterval = 200 * time.Millisecond
	cfg.DispatchActiveInterval = 150 * time.Millisecond
	cfg.DispatchSaturationRetry = 300 * time.Millisecond

	srv := server.New(cfg, pool, rdb, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Router)
	ctx, cancel := context.WithCancel(bg)
	srv.Dispatch.Start(ctx)

	t.Cleanup(func() {
		cancel()
		srv.Dispatch.Wait()
		ts.Close()
		_ = rdb.Close()
		pool.Close()
	})
	return ts, srv, pool, rdb
}

func TestPhase4DispatchRacesExpiryAndOrphanRecovery(t *testing.T) {
	ts, srv, pool, rdb := setupDispatchTestEnv(t)
	const whSecret = "test-webhook-secret"
	bg := context.Background()
	_ = rdb.Del(bg, locations.KeyRidersGeo).Err()

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	if err := json.NewDecoder(evResp.Body).Decode(&ev); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	r1, r2 := ev.Riders[0], ev.Riders[1]
	rest := ev.Restaurants[0]
	cust := ev.Customers[0]

	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM payment_events WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		for _, r := range ev.Riders {
			_ = rdb.ZRem(c, locations.KeyRidersGeo, r.ID).Err()
			_ = rdb.Del(c, locations.OnlineKey(r.ID), locations.PosKey(r.ID), locations.ActiveOrdersKey(r.ID)).Err()
			_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r.ID)
		}
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	// 1. Expanding radius: place r1 at ~10km away (outside 3km & 8km, inside 20km).
	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":13.0616,"lng":77.5946}`)
	p1.Body.Close()

	// Empty offers must serialize as [].
	emptyOffers := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r2.ID+"/offers", r2.Token, "", "")
	defer emptyOffers.Body.Close()
	if eb, _ := io.ReadAll(emptyOffers.Body); !strings.Contains(string(eb), `"offers":[]`) {
		t.Fatalf("expected offers:[], got %s", eb)
	}

	order1 := createReadyOrder(t, ts.URL, whSecret, cust.Token, rest.Token, rest.ID, "p4-o1", "100")
	offer1, gotOrder1 := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	if gotOrder1 != order1 {
		t.Fatalf("got offer for order %s, want %s", gotOrder1, order1)
	}

	// IDOR: rider 2 cannot list or accept rider 1's offers.
	idorList := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r1.ID+"/offers", r2.Token, "", "")
	defer idorList.Body.Close()
	assertErrorEnvelope(t, idorList, http.StatusForbidden, "FORBIDDEN")

	idorAccept := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+offer1+"/accept", r2.Token, "", "")
	defer idorAccept.Body.Close()
	assertErrorEnvelope(t, idorAccept, http.StatusForbidden, "FORBIDDEN")

	// 2. G1 double-accept race: 10 concurrent accepts on same offer -> 1 x 200, 9 x 409!
	var wg sync.WaitGroup
	var okCount, conflictCount atomic.Int32
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+offer1+"/accept", r1.Token, "", "")
			defer resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusConflict:
				conflictCount.Add(1)
			default:
				b, _ := io.ReadAll(resp.Body)
				t.Errorf("unexpected accept status=%d body=%s", resp.StatusCode, b)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 1 || conflictCount.Load() != 9 {
		t.Fatalf("double-accept race: ok=%d conflict=%d, want 1/9", okCount.Load(), conflictCount.Load())
	}

	// Order status must remain READY after accept, with assigned_rider_id = r1.
	g1 := doAuthJSON(t, http.MethodGet, ts.URL+"/api/orders/"+order1, cust.Token, "", "")
	defer g1.Body.Close()
	var g1b struct {
		Status          string  `json:"status"`
		AssignedRiderID *string `json:"assigned_rider_id"`
	}
	_ = json.NewDecoder(g1.Body).Decode(&g1b)
	if g1b.Status != "READY" || g1b.AssignedRiderID == nil || *g1b.AssignedRiderID != r1.ID {
		t.Fatalf("unexpected order1 after accept: %+v", g1b)
	}

	// 3. Late accept after 30s timeout: expire offer in DB via NOW(), verify 409 OFFER_EXPIRED + re-dispatch to r1!
	p2 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r2.ID+"/location", r2.Token, "", `{"lat":12.9750,"lng":77.5950}`)
	p2.Body.Close()
	order2 := createReadyOrder(t, ts.URL, whSecret, cust.Token, rest.Token, rest.ID, "p4-o2", "120")
	offer2, _ := waitForOffer(t, ts.URL, r2.ID, r2.Token, 5*time.Second)

	if _, err := pool.Exec(bg, `UPDATE dispatch_offers SET expires_at = NOW() - interval '1 second' WHERE id = $1`, offer2); err != nil {
		t.Fatalf("backdate offer2: %v", err)
	}
	// Expired offers must be hidden from GET /api/riders/{id}/offers even before the sweeper runs.
	hiddenResp := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r2.ID+"/offers", r2.Token, "", "")
	defer hiddenResp.Body.Close()
	if hb, _ := io.ReadAll(hiddenResp.Body); !strings.Contains(string(hb), `"offers":[]`) {
		t.Fatalf("expected expired offer hidden from /offers, got %s", hb)
	}
	late := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r2.ID+"/offers/"+offer2+"/accept", r2.Token, "", "")
	defer late.Body.Close()
	assertErrorEnvelope(t, late, http.StatusConflict, "OFFER_EXPIRED")

	// r1 (untried for order2) should now receive order2's offer!
	offer2R1, gotOrder2 := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	if gotOrder2 != order2 {
		t.Fatalf("expected re-dispatch of %s to r1, got %s", order2, gotOrder2)
	}
	acc2 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+offer2R1+"/accept", r1.Token, "", "")
	defer acc2.Body.Close()
	if acc2.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(acc2.Body)
		t.Fatalf("r1 accept order2 = %d body=%s", acc2.StatusCode, b)
	}

	// 4. Cancel releases capacity on r1 (active_count drops from 2 -> 1).
	cancel1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+order1+"/status", rest.Token, "", `{"status":"CANCELLED"}`)
	defer cancel1.Body.Close()
	if cancel1.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(cancel1.Body)
		t.Fatalf("cancel order1 = %d body=%s", cancel1.StatusCode, b)
	}
	var ac int
	if err := pool.QueryRow(bg, `SELECT active_count FROM riders WHERE id = $1`, r1.ID).Scan(&ac); err != nil || ac != 1 {
		t.Fatalf("expected r1 active_count=1 after cancel, got %d (err=%v)", ac, err)
	}

	// 5. Complete order2: PICKED_UP -> DELIVERED releases r1 active_count to 0.
	pu := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+order2+"/status", r1.Token, "", `{"status":"PICKED_UP"}`)
	pu.Body.Close()
	del := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+order2+"/status", r1.Token, "", `{"status":"DELIVERED"}`)
	del.Body.Close()
	if pu.StatusCode != http.StatusOK || del.StatusCode != http.StatusOK {
		t.Fatalf("pickup/deliver failed: %d / %d", pu.StatusCode, del.StatusCode)
	}
	if err := pool.QueryRow(bg, `SELECT active_count FROM riders WHERE id = $1`, r1.ID).Scan(&ac); err != nil || ac != 0 {
		t.Fatalf("expected r1 active_count=0 after deliver, got %d (err=%v)", ac, err)
	}

	// 6. Orphan reconciliation: insert READY unassigned order directly with NO dispatch_jobs row.
	orphanID := uuid.New()
	if _, err := pool.Exec(bg, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, ready_at)
		VALUES ($1, $2, $3, 'READY', 55.00, 12.9716, 77.5946, 12.98, 77.60, NOW())
	`, orphanID, cust.ID, rest.ID); err != nil {
		t.Fatalf("insert orphan: %v", err)
	}
	srv.Dispatch.WakeSweeper()
	_, gotOrphan := waitForOffer(t, ts.URL, r2.ID, r2.Token, 5*time.Second)
	if gotOrphan != orphanID.String() {
		t.Fatalf("expected orphan order %s offered to r2, got %s", orphanID, gotOrphan)
	}
}

func TestPhase4CapacityAndSaturationRecovery(t *testing.T) {
	ts, _, pool, rdb := setupDispatchTestEnv(t)
	const whSecret = "test-webhook-secret"
	bg := context.Background()
	_ = rdb.Del(bg, locations.KeyRidersGeo).Err()

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	_ = json.NewDecoder(evResp.Body).Decode(&ev)
	r1, rest, cust := ev.Riders[0], ev.Restaurants[0], ev.Customers[0]

	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM payment_events WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_ = rdb.ZRem(c, locations.KeyRidersGeo, r1.ID).Err()
		_ = rdb.Del(c, locations.OnlineKey(r1.ID), locations.PosKey(r1.ID), locations.ActiveOrdersKey(r1.ID)).Err()
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r1.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	p1 := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/location", r1.Token, "", `{"lat":12.9717,"lng":77.5947}`)
	p1.Body.Close()

	var orderIDs []string
	for i := 0; i < 3; i++ {
		orderIDs = append(orderIDs, createReadyOrder(t, ts.URL, whSecret, cust.Token, rest.Token, rest.ID, fmt.Sprintf("cap-o%d", i), "50"))
	}

	var offerList []struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r1.ID+"/offers", r1.Token, "", "")
		var body struct {
			Offers []struct {
				OfferID string `json:"offer_id"`
				OrderID string `json:"order_id"`
			} `json:"offers"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if len(body.Offers) == 3 {
			offerList = body.Offers
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(offerList) != 3 {
		t.Fatalf("expected 3 pending offers on r1, got %d", len(offerList))
	}

	// Fire accept on all 3 concurrently -> EXACTLY 2 succeed, 1 fails with 409!
	var wg sync.WaitGroup
	var okCount, failCount atomic.Int32
	for _, off := range offerList {
		wg.Add(1)
		go func(oid string) {
			defer wg.Done()
			resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/riders/"+r1.ID+"/offers/"+oid+"/accept", r1.Token, "", "")
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				okCount.Add(1)
			} else if resp.StatusCode == http.StatusConflict {
				failCount.Add(1)
			} else {
				b, _ := io.ReadAll(resp.Body)
				t.Errorf("unexpected status=%d body=%s", resp.StatusCode, b)
			}
		}(off.OfferID)
	}
	wg.Wait()
	if okCount.Load() != 2 || failCount.Load() != 1 {
		t.Fatalf("capacity race: ok=%d fail=%d, want 2/1", okCount.Load(), failCount.Load())
	}

	// Verify 0 leftover pending offers on full rider (3rd cancelled immediately post-commit).
	remResp := doAuthJSON(t, http.MethodGet, ts.URL+"/api/riders/"+r1.ID+"/offers", r1.Token, "", "")
	defer remResp.Body.Close()
	if rb, _ := io.ReadAll(remResp.Body); !strings.Contains(string(rb), `"offers":[]`) {
		t.Fatalf("expected 0 leftover pending offers on full rider, got %s", rb)
	}

	// Deliver one assigned order -> the 3rd waiting order must be offered automatically!
	var acceptedOrder string
	for _, oid := range orderIDs {
		var rid *string
		_ = pool.QueryRow(bg, `SELECT assigned_rider_id::text FROM orders WHERE id = $1`, oid).Scan(&rid)
		if rid != nil && *rid == r1.ID {
			acceptedOrder = oid
			break
		}
	}
	pu := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+acceptedOrder+"/status", r1.Token, "", `{"status":"PICKED_UP"}`)
	pu.Body.Close()
	del := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+acceptedOrder+"/status", r1.Token, "", `{"status":"DELIVERED"}`)
	del.Body.Close()

	_, recoveredOrder := waitForOffer(t, ts.URL, r1.ID, r1.Token, 5*time.Second)
	if recoveredOrder == "" {
		t.Fatalf("expected waiting 3rd order to be re-offered after rider delivered")
	}
}

func TestPhase4SweeperDrainsNonRequeuedExpiredOffers(t *testing.T) {
	ts, pool, _ := setupTestEnv(t, true)
	bg := context.Background()
	eng := dispatch.NewEngine(pool, nil, nil, config.Defaults(), slog.New(slog.NewJSONHandler(io.Discard, nil)))

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders      []struct{ ID string } `json:"riders"`
		Restaurants []struct{ ID string } `json:"restaurants"`
		Customers   []struct{ ID string } `json:"customers"`
	}
	if err := json.NewDecoder(evResp.Body).Decode(&ev); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	r1, rest, cust := ev.Riders[0], ev.Restaurants[0], ev.Customers[0]
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r1.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		_, _ = pool.Exec(c, `DELETE FROM users WHERE id = $1`, cust.ID)
	})

	// Insert 55 CANCELLED orders (> expiryBatchSize=50) sorting BEFORE 1 READY order so the READY order lands in batch 2.
	const cancelledCount = 55
	orderIDs := make([]string, 0, cancelledCount+1)
	for i := 1; i <= cancelledCount; i++ {
		oid := fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		orderIDs = append(orderIDs, oid)
		if _, err := pool.Exec(bg, `
			INSERT INTO orders (id, customer_id, restaurant_id, status, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, cancelled_at)
			VALUES ($1, $2, $3, 'CANCELLED', 10.00, 12.9716, 77.5946, 12.98, 77.60, NOW())
		`, oid, cust.ID, rest.ID); err != nil {
			t.Fatalf("insert cancelled order %d: %v", i, err)
		}
		if _, err := pool.Exec(bg, `
			INSERT INTO dispatch_offers (id, order_id, rider_id, status, expires_at)
			VALUES ($1, $2, $3, 'PENDING', NOW() - interval '1 second')
		`, uuid.New(), oid, r1.ID); err != nil {
			t.Fatalf("insert expired offer %d: %v", i, err)
		}
	}

	readyID := "ffffffff-ffff-4fff-8fff-000000000001"
	orderIDs = append(orderIDs, readyID)
	if _, err := pool.Exec(bg, `
		INSERT INTO orders (id, customer_id, restaurant_id, status, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, ready_at)
		VALUES ($1, $2, $3, 'READY', 10.00, 12.9716, 77.5946, 12.98, 77.60, NOW())
	`, readyID, cust.ID, rest.ID); err != nil {
		t.Fatalf("insert ready order: %v", err)
	}
	if _, err := pool.Exec(bg, `
		INSERT INTO dispatch_offers (id, order_id, rider_id, status, expires_at)
		VALUES ($1, $2, $3, 'PENDING', NOW() - interval '1 second')
	`, uuid.New(), readyID, r1.ID); err != nil {
		t.Fatalf("insert ready expired offer: %v", err)
	}

	eng.SweepOnce(bg)

	var expiredCount int
	if err := pool.QueryRow(bg, `SELECT count(*) FROM dispatch_offers WHERE order_id = ANY($1::uuid[]) AND status = 'EXPIRED'`, orderIDs).Scan(&expiredCount); err != nil {
		t.Fatalf("count expired offers: %v", err)
	}
	if expiredCount != len(orderIDs) {
		t.Fatalf("expected all %d expired offers drained in one SweepOnce, got %d", len(orderIDs), expiredCount)
	}

	var requeued int
	if err := pool.QueryRow(bg, `SELECT count(*) FROM dispatch_jobs WHERE order_id = $1`, readyID).Scan(&requeued); err != nil {
		t.Fatalf("check ready dispatch job: %v", err)
	}
	if requeued != 1 {
		t.Fatalf("expected ready order %s in batch 2 to be re-enqueued, got %d", readyID, requeued)
	}
}
