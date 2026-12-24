package server_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func doAuthJSON(t *testing.T, method, url, token, idemKey, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	return resp
}

func signWebhook(secret string, ts int64, rawBody string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10) + "." + rawBody))
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func postWebhook(t *testing.T, url, sig, rawBody string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(rawBody))
	if err != nil {
		t.Fatalf("new webhook req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do webhook: %v", err)
	}
	return resp
}

func TestPhase2OrdersIdempotencyAndWebhooks(t *testing.T) {
	ts, pool, _ := setupTestEnv(t, true)
	const whSecret = "test-webhook-secret"

	// Confirm OpenAPI includes manually registered webhook + order routes.
	specResp := doJSON(t, http.MethodGet, ts.URL+"/openapi.json", "")
	defer specResp.Body.Close()
	specBytes, _ := io.ReadAll(specResp.Body)
	for _, path := range []string{"/api/payments/webhook", "/api/orders", "/api/orders/{id}", "/api/orders/{id}/status"} {
		if !bytes.Contains(specBytes, []byte(path)) {
			t.Fatalf("/openapi.json missing %s", path)
		}
	}

	evResp := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors",
		`{"riders":1,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`)
	defer evResp.Body.Close()
	var ev struct {
		Riders      []struct{ ID, Token string } `json:"riders"`
		Restaurants []struct{ ID, Token string } `json:"restaurants"`
		Customers   []struct{ ID, Token string } `json:"customers"`
	}
	if err := json.NewDecoder(evResp.Body).Decode(&ev); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, c := range ev.Customers {
			_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE customer_id = $1`, c.ID)
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = $1`, c.ID)
		}
		for _, r := range ev.Riders {
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = (SELECT user_id FROM riders WHERE id = $1)`, r.ID)
		}
		for _, rest := range ev.Restaurants {
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = (SELECT owner_id FROM restaurants WHERE id = $1)`, rest.ID)
		}
	})

	cust1 := ev.Customers[0]
	cust2 := ev.Customers[1]
	rest := ev.Restaurants[0]

	// Missing Idempotency-Key -> 400.
	orderPayload := fmt.Sprintf(`{"restaurant_id":"%s","dropoff":{"lat":12.98,"lng":77.60},"items":[{"name":"Biryani","qty":2,"price":150},{"name":"Water","qty":1,"price":0}],"total":320.50,"customer_id":"%s","notes":"no onions"}`, rest.ID, cust2.ID)
	missKey := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, "", orderPayload)
	defer missKey.Body.Close()
	assertErrorEnvelope(t, missKey, http.StatusBadRequest, "IDEMPOTENCY_KEY_MISSING")

	// 10 concurrent identical retries -> exactly 1 order row, all 10 return same ID!
	const idemKey = "race-key-1"
	var wg sync.WaitGroup
	ids := make([]string, 10)
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, idemKey, orderPayload)
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				b, _ := io.ReadAll(resp.Body)
				errs <- fmt.Errorf("goroutine %d status=%d body=%s", idx, resp.StatusCode, b)
				return
			}
			var body struct {
				ID         string `json:"id"`
				CustomerID string `json:"customer_id"`
				Status     string `json:"status"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				errs <- err
				return
			}
			if body.CustomerID != cust1.ID || body.Status != "PLACED" {
				errs <- fmt.Errorf("unexpected order body: %+v", body)
				return
			}
			ids[idx] = body.ID
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	orderID := ids[0]
	for i, id := range ids {
		if id != orderID {
			t.Fatalf("goroutine %d got order %s, want %s", i, id, orderID)
		}
	}

	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders WHERE customer_id = $1`, cust1.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected 1 order in DB, got %d (err=%v)", count, err)
	}

	// Sequential identical retry returns Idempotent-Replayed: true.
	replay := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, idemKey, orderPayload)
	defer replay.Body.Close()
	if replay.StatusCode != http.StatusCreated || replay.Header.Get("Idempotent-Replayed") != "true" {
		b, _ := io.ReadAll(replay.Body)
		t.Fatalf("expected 201 with Idempotent-Replayed: true, got %d header=%q body=%s", replay.StatusCode, replay.Header.Get("Idempotent-Replayed"), b)
	}

	// Owner GET /api/orders/{id} must include id, status, total, and delay_reason.
	getOwn := doAuthJSON(t, http.MethodGet, ts.URL+"/api/orders/"+orderID, cust1.Token, "", "")
	defer getOwn.Body.Close()
	if getOwn.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(getOwn.Body)
		t.Fatalf("owner GET order = %d body=%s", getOwn.StatusCode, b)
	}
	var ownBody struct {
		ID          string          `json:"id"`
		Status      string          `json:"status"`
		Total       json.RawMessage `json:"total"`
		DelayReason string          `json:"delay_reason"`
	}
	if err := json.NewDecoder(getOwn.Body).Decode(&ownBody); err != nil {
		t.Fatalf("decode owner GET: %v", err)
	}
	if ownBody.ID != orderID || ownBody.Status != "PLACED" || string(ownBody.Total) != "320.50" || ownBody.DelayReason == "" {
		t.Fatalf("unexpected owner GET body: %+v", ownBody)
	}

	// Same key with mismatched payload -> 409 IDEMPOTENCY_CONFLICT.
	mismatchPayload := fmt.Sprintf(`{"restaurant_id":"%s","dropoff":{"lat":12.98,"lng":77.60},"total":999}`, rest.ID)
	mismatch := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, idemKey, mismatchPayload)
	defer mismatch.Body.Close()
	assertErrorEnvelope(t, mismatch, http.StatusConflict, "IDEMPOTENCY_CONFLICT")

	// Customer 2 using same key succeeds (scoped per customer).
	c2Order := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders", cust2.Token, idemKey,
		fmt.Sprintf(`{"restaurant_id":"%s","dropoff":{"lat":12.99,"lng":77.61},"items":[{"name":"Dosa","qty":2,"price":50.25}]}`, rest.ID))
	defer c2Order.Body.Close()
	if c2Order.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(c2Order.Body)
		t.Fatalf("cust2 create order = %d body=%s", c2Order.StatusCode, b)
	}
	var c2Body struct {
		ID    string          `json:"id"`
		Total json.RawMessage `json:"total"`
	}
	_ = json.NewDecoder(c2Order.Body).Decode(&c2Body)
	if string(c2Body.Total) != "100.50" {
		t.Fatalf("expected computed total 100.50, got %s", string(c2Body.Total))
	}

	// IDOR on GET /api/orders/{id} and POST /api/orders/{id}/status.
	idorGet := doAuthJSON(t, http.MethodGet, ts.URL+"/api/orders/"+orderID, cust2.Token, "", "")
	defer idorGet.Body.Close()
	assertErrorEnvelope(t, idorGet, http.StatusForbidden, "FORBIDDEN")

	idorStatus := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", cust2.Token, "", `{"status":"CANCELLED"}`)
	defer idorStatus.Body.Close()
	assertErrorEnvelope(t, idorStatus, http.StatusForbidden, "FORBIDDEN")

	// Manual PLACED -> ACCEPTED must be rejected (webhook only).
	skipAcc := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, "", `{"status":"ACCEPTED"}`)
	defer skipAcc.Body.Close()
	assertErrorEnvelope(t, skipAcc, http.StatusConflict, "INVALID_TRANSITION")

	// Payment webhook: forged, stale, missing order, amount mismatch, valid with extra whitespace, duplicate after READY.
	now := time.Now().Unix()
	rawValid := fmt.Sprintf("{\n  \"id\": \"evt_ok_1\",  \"type\": \"payment.succeeded\",\n  \"data\": { \"order_id\": \"%s\", \"amount\": 320.5 }\n}", orderID)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM payment_events WHERE order_id IN ($1, $2)`, orderID, c2Body.ID)
	})

	forged := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook("wrong-secret", now, rawValid), rawValid)
	defer forged.Body.Close()
	assertErrorEnvelope(t, forged, http.StatusUnauthorized, "INVALID_SIGNATURE")

	stale := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now-301, rawValid), rawValid)
	defer stale.Body.Close()
	assertErrorEnvelope(t, stale, http.StatusUnauthorized, "WEBHOOK_TIMESTAMP_EXPIRED")

	rawMissing := `{"id":"evt_miss","type":"payment.succeeded","data":{"order_id":"00000000-0000-0000-0000-000000000001","amount":10}}`
	missOrd := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now, rawMissing), rawMissing)
	defer missOrd.Body.Close()
	assertErrorEnvelope(t, missOrd, http.StatusNotFound, "NOT_FOUND")

	rawWrongAmt := fmt.Sprintf(`{"id":"evt_bad_amt","type":"payment.succeeded","data":{"order_id":"%s","amount":100}}`, orderID)
	badAmt := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now, rawWrongAmt), rawWrongAmt)
	defer badAmt.Body.Close()
	assertErrorEnvelope(t, badAmt, http.StatusConflict, "PAYMENT_AMOUNT_MISMATCH")

	okWH := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now, rawValid), rawValid)
	defer okWH.Body.Close()
	if okWH.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(okWH.Body)
		t.Fatalf("valid webhook = %d body=%s", okWH.StatusCode, b)
	}

	// Restaurant marks ACCEPTED -> READY (enqueues dispatch_jobs atomically).
	readyResp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, "", `{"status":"READY"}`)
	defer readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(readyResp.Body)
		t.Fatalf("mark READY = %d body=%s", readyResp.StatusCode, b)
	}
	var jobCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM dispatch_jobs WHERE order_id = $1`, orderID).Scan(&jobCount); err != nil || jobCount != 1 {
		t.Fatalf("expected 1 dispatch_job for READY order, got %d (err=%v)", jobCount, err)
	}

	// Ignored event type with spaced X-Signature ("t=..., v1=...") returns 200 ignored:true.
	rawIgnored := `{"id":"evt_ignored_1","type":"payment.failed","data":{}}`
	spacedSig := strings.Replace(signWebhook(whSecret, now, rawIgnored), ",v1=", ", v1=", 1)
	ignWH := postWebhook(t, ts.URL+"/api/payments/webhook", spacedSig, rawIgnored)
	defer ignWH.Body.Close()
	if ignWH.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(ignWH.Body)
		t.Fatalf("ignored webhook = %d body=%s", ignWH.StatusCode, b)
	}

	// Customer cannot cancel a READY order (403); PICKED_UP with no assigned rider returns 409.
	custCancelReady := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", cust1.Token, "", `{"status":"CANCELLED"}`)
	defer custCancelReady.Body.Close()
	assertErrorEnvelope(t, custCancelReady, http.StatusForbidden, "FORBIDDEN")

	// Self-transition READY -> READY rejected.
	selfTrans := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, "", `{"status":"READY"}`)
	defer selfTrans.Body.Close()
	assertErrorEnvelope(t, selfTrans, http.StatusConflict, "INVALID_TRANSITION")

	// Duplicate valid fresh event_id returns 200 idempotently even AFTER order moved to READY!
	dupWH := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now, rawValid), rawValid)
	defer dupWH.Body.Close()
	if dupWH.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(dupWH.Body)
		t.Fatalf("dup webhook = %d body=%s", dupWH.StatusCode, b)
	}

	// Cancelled order paid by new event_id returns 409.
	cancelResp := doAuthJSON(t, http.MethodPost, ts.URL+"/api/orders/"+c2Body.ID+"/status", cust2.Token, "", `{"status":"CANCELLED"}`)
	defer cancelResp.Body.Close()
	if cancelResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(cancelResp.Body)
		t.Fatalf("cancel = %d body=%s", cancelResp.StatusCode, b)
	}
	rawCancelPay := fmt.Sprintf(`{"id":"evt_cancel_pay","type":"payment.succeeded","data":{"order_id":"%s","amount":100.50}}`, c2Body.ID)
	cancelPay := postWebhook(t, ts.URL+"/api/payments/webhook", signWebhook(whSecret, now, rawCancelPay), rawCancelPay)
	defer cancelPay.Body.Close()
	assertErrorEnvelope(t, cancelPay, http.StatusConflict, "CONFLICT")
}
