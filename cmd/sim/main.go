package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type evalActorsResp struct {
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

type simConfig struct {
	baseURL       string
	riders        int
	orders        int
	restaurants   int
	customers     int
	capacity      int
	duration      time.Duration
	drain         time.Duration
	webhookSecret string
	dbURL         string
	chaosDouble   bool
	sseWatchers   int
	centerLat     float64
	centerLng     float64
}

func main() {
	var c simConfig
	flag.StringVar(&c.baseURL, "base", "http://localhost:8080", "Base URL of Tomato Live server")
	flag.IntVar(&c.riders, "riders", 100, "Number of rider actors")
	flag.IntVar(&c.orders, "orders", 300, "Total orders to create")
	flag.IntVar(&c.restaurants, "restaurants", 10, "Number of restaurant actors")
	flag.IntVar(&c.customers, "customers", 50, "Number of customer actors")
	flag.IntVar(&c.capacity, "capacity", 2, "Rider capacity")
	flag.DurationVar(&c.duration, "duration", 2*time.Minute, "Duration over which orders are released")
	flag.DurationVar(&c.drain, "drain", 60*time.Second, "Drain window after order creation ends")
	flag.StringVar(&c.webhookSecret, "webhook-secret", os.Getenv("PAYMENT_WEBHOOK_SECRET"), "Payment webhook HMAC secret")
	flag.StringVar(&c.dbURL, "db-url", os.Getenv("DATABASE_URL"), "Optional Postgres URL for SQL invariant verification")
	flag.BoolVar(&c.chaosDouble, "chaos-double-accept", false, "Fire duplicate concurrent accept requests on offers")
	flag.IntVar(&c.sseWatchers, "sse-watchers", 5, "Number of concurrent SSE order watchers")
	flag.Float64Var(&c.centerLat, "lat", 12.9716, "City center latitude")
	flag.Float64Var(&c.centerLng, "lng", 77.5946, "City center longitude")
	flag.Parse()

	c.baseURL = strings.TrimRight(c.baseURL, "/")
	if c.webhookSecret == "" {
		fatalf("webhook secret required (-webhook-secret or PAYMENT_WEBHOOK_SECRET)")
	}

	client := &http.Client{
		Timeout: 20 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 512,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	fmt.Printf("Tomato Live Simulator: base=%s riders=%d orders=%d duration=%s capacity=%d chaos=%v\n",
		c.baseURL, c.riders, c.orders, c.duration, c.capacity, c.chaosDouble)

	// 1. Create eval actors.
	evalBody := fmt.Sprintf(
		`{"riders":%d,"restaurants":%d,"customers":%d,"near":{"lat":%f,"lng":%f},"rider_capacity":%d}`,
		c.riders, c.restaurants, c.customers, c.centerLat, c.centerLng, c.capacity,
	)
	var actors evalActorsResp
	status, raw, err := doReq(context.Background(), client, http.MethodPost, c.baseURL+"/api/eval/actors", "", "", evalBody)
	if err != nil || status != http.StatusOK {
		fatalf("create eval actors failed: status=%d err=%v body=%s", status, err, raw)
	}
	if err := json.Unmarshal(raw, &actors); err != nil {
		fatalf("decode eval actors: %v", err)
	}
	fmt.Printf("Created %d riders, %d restaurants, %d customers\n", len(actors.Riders), len(actors.Restaurants), len(actors.Customers))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		deliveredCount atomic.Int64
		acceptedCount  atomic.Int64
		doubleWins     atomic.Int64
		createdCount   atomic.Int64
		readyCount     atomic.Int64
		apiErrors      atomic.Int64
		sseSnapshots   atomic.Int64
		sseEvents      atomic.Int64
		sseFailures    atomic.Int64
		orderMu        sync.Mutex
		orderIDs       = make([]string, 0, c.orders)
		orderSet       = make(map[string]struct{}, c.orders)
		acceptedByOrd  = make(map[string][]string)
		acceptMu       sync.Mutex
	)

	// 2. Start rider goroutines (5s location ping, 1s offer poll, accept, pickup, deliver).
	var riderWG sync.WaitGroup
	for i, r := range actors.Riders {
		riderWG.Add(1)
		go func(idx int, riderID, token string) {
			defer riderWG.Done()
			lat := c.centerLat + (rand.Float64()-0.5)*0.08
			lng := c.centerLng + (rand.Float64()-0.5)*0.08
			dLat := (rand.Float64() - 0.5) * 0.002
			dLng := (rand.Float64() - 0.5) * 0.002

			ping := func() {
				lat += dLat
				lng += dLng
				body := fmt.Sprintf(`{"lat":%.6f,"lng":%.6f}`, lat, lng)
				st, _, err := doReq(ctx, client, http.MethodPost, c.baseURL+"/api/riders/"+riderID+"/location", token, "", body)
				if err != nil && ctx.Err() == nil {
					apiErrors.Add(1)
				} else if st != http.StatusOK && ctx.Err() == nil {
					apiErrors.Add(1)
				}
			}

			// Initial ping immediately so riders come online before orders hit READY.
			ping()
			pingTicker := time.NewTicker(5 * time.Second)
			pollTicker := time.NewTicker(1 * time.Second)
			defer pingTicker.Stop()
			defer pollTicker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-pingTicker.C:
					ping()
				case <-pollTicker.C:
					st, body, err := doReq(ctx, client, http.MethodGet, c.baseURL+"/api/riders/"+riderID+"/offers", token, "", "")
					if err != nil || st != http.StatusOK {
						continue
					}
					var resp struct {
						Offers []struct {
							OfferID string `json:"offer_id"`
							OrderID string `json:"order_id"`
						} `json:"offers"`
					}
					if json.Unmarshal(body, &resp) != nil {
						continue
					}
					for _, off := range resp.Offers {
						won, doubleWin := acceptOffer(ctx, client, c.baseURL, riderID, off.OfferID, token, c.chaosDouble)
						if doubleWin {
							doubleWins.Add(1)
						}
						if !won {
							continue
						}
						acceptedCount.Add(1)
						acceptMu.Lock()
						acceptedByOrd[off.OrderID] = append(acceptedByOrd[off.OrderID], riderID)
						acceptMu.Unlock()

						// Simulate short pickup + delivery time so capacity turns over naturally.
						go func(oid string) {
							if !sleepCtx(ctx, time.Duration(300+rand.IntN(700))*time.Millisecond) {
								return
							}
							if st, _, err := doReq(ctx, client, http.MethodPost, c.baseURL+"/api/orders/"+oid+"/status", token, "", `{"status":"PICKED_UP"}`); err != nil || st != http.StatusOK {
								if ctx.Err() == nil {
									apiErrors.Add(1)
								}
								return
							}
							if !sleepCtx(ctx, time.Duration(500+rand.IntN(1000))*time.Millisecond) {
								return
							}
							if st, _, err := doReq(ctx, client, http.MethodPost, c.baseURL+"/api/orders/"+oid+"/status", token, "", `{"status":"DELIVERED"}`); err != nil || st != http.StatusOK {
								if ctx.Err() == nil {
									apiErrors.Add(1)
								}
								return
							}
							deliveredCount.Add(1)
						}(off.OrderID)
					}
				}
			}
		}(i, r.ID, r.Token)
	}

	// Give riders a moment to send their initial ping.
	time.Sleep(1 * time.Second)

	// 3. Release orders in realistic bursts across c.duration.
	var sseWG sync.WaitGroup
	var watched atomic.Int32
	startTime := time.Now()
	interval := time.Duration(0)
	if c.orders > 1 && c.duration > 0 {
		interval = c.duration / time.Duration(c.orders)
	}

	var orderWG sync.WaitGroup
	for i := 0; i < c.orders; i++ {
		if interval > 0 {
			// Jittered release around target time to create concurrent bursts.
			target := startTime.Add(time.Duration(i) * interval)
			if wait := time.Until(target); wait > 0 {
				time.Sleep(wait)
			}
		}
		orderWG.Add(1)
		go func(idx int) {
			defer orderWG.Done()
			cust := actors.Customers[idx%len(actors.Customers)]
			rest := actors.Restaurants[idx%len(actors.Restaurants)]
			dropLat := c.centerLat + (rand.Float64()-0.5)*0.06
			dropLng := c.centerLng + (rand.Float64()-0.5)*0.06
			total := 100 + (idx % 50)
			payload := fmt.Sprintf(`{"restaurant_id":"%s","dropoff":{"lat":%.6f,"lng":%.6f},"total":%d}`, rest.ID, dropLat, dropLng, total)
			idemKey := fmt.Sprintf("sim-%s-%d", uuid.NewString(), idx)

			st, body, err := doReq(ctx, client, http.MethodPost, c.baseURL+"/api/orders", cust.Token, idemKey, payload)
			if err != nil || st != http.StatusCreated {
				apiErrors.Add(1)
				return
			}
			var ord struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(body, &ord) != nil || ord.ID == "" {
				apiErrors.Add(1)
				return
			}
			createdCount.Add(1)
			orderMu.Lock()
			orderIDs = append(orderIDs, ord.ID)
			orderSet[ord.ID] = struct{}{}
			orderMu.Unlock()

			// Attach up to c.sseWatchers SSE watchers right after creation.
			if int(watched.Add(1)) <= c.sseWatchers {
				sseWG.Add(1)
				go func(oid, tok string) {
					defer sseWG.Done()
					snaps, evs, ok := watchSSE(ctx, c.baseURL, oid, tok)
					if ok {
						sseSnapshots.Add(snaps)
						sseEvents.Add(evs)
					} else {
						sseFailures.Add(1)
					}
				}(ord.ID, cust.Token)
			}

			rawPay := fmt.Sprintf(`{"id":"sim_evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`, uuid.NewString(), ord.ID, total)
			sig := signWebhook(c.webhookSecret, time.Now().Unix(), rawPay)
			wst, _, werr := doWebhook(ctx, client, c.baseURL+"/api/payments/webhook", sig, rawPay)
			if werr != nil || wst != http.StatusOK {
				apiErrors.Add(1)
				return
			}

			rst, _, rerr := doReq(ctx, client, http.MethodPost, c.baseURL+"/api/orders/"+ord.ID+"/status", rest.Token, "", `{"status":"READY"}`)
			if rerr != nil || rst != http.StatusOK {
				apiErrors.Add(1)
				return
			}
			readyCount.Add(1)
		}(i)
	}
	orderWG.Wait()
	fmt.Printf("All orders submitted in %s: created=%d ready=%d accepted=%d delivered=%d api_errors=%d\n",
		time.Since(startTime).Round(time.Millisecond), createdCount.Load(), readyCount.Load(), acceptedCount.Load(), deliveredCount.Load(), apiErrors.Load())

	// 4. Drain until all ready orders are delivered (or drain deadline expires).
	drainDeadline := time.Now().Add(c.drain)
	for time.Now().Before(drainDeadline) {
		if deliveredCount.Load() >= readyCount.Load() && readyCount.Load() > 0 {
			break
		}
		time.Sleep(1 * time.Second)
	}
	cancel()
	riderWG.Wait()
	sseWG.Wait()

	fmt.Printf("Final counts: created=%d ready=%d accepted=%d delivered=%d api_errors=%d\n",
		createdCount.Load(), readyCount.Load(), acceptedCount.Load(), deliveredCount.Load(), apiErrors.Load())
	fmt.Printf("SSE watchers: snapshots=%d events=%d failures=%d\n",
		sseSnapshots.Load(), sseEvents.Load(), sseFailures.Load())

	// 5. Verify API-side double-assignment invariant.
	violations := 0
	acceptMu.Lock()
	for oid, rids := range acceptedByOrd {
		if len(rids) > 1 {
			fmt.Printf("VIOLATION: order %s accepted by %d riders: %v\n", oid, len(rids), rids)
			violations++
		}
	}
	acceptMu.Unlock()

	if doubleWins.Load() > 0 {
		fmt.Printf("VIOLATION: %d offer(s) returned >1 HTTP 200 during chaos double-accept\n", doubleWins.Load())
		violations++
	}
	if apiErrors.Load() > 0 {
		fmt.Printf("VIOLATION: %d unexpected API errors\n", apiErrors.Load())
		violations++
	}
	if sseFailures.Load() > 0 {
		fmt.Printf("VIOLATION: %d SSE watcher failures\n", sseFailures.Load())
		violations++
	}

	// 6. Optional Postgres invariant verification & dispatch latency percentiles.
	if c.dbURL != "" {
		riderIDs := make([]string, len(actors.Riders))
		for i, r := range actors.Riders {
			riderIDs[i] = r.ID
		}
		sqlViolations, err := checkSQLInvariants(c.dbURL, riderIDs, orderIDs, orderSet)
		if err != nil {
			fatalf("SQL invariant check error: %v", err)
		}
		violations += sqlViolations
	}

	if violations > 0 {
		fatalf("FAIL: %d invariant violation(s) detected", violations)
	}
	fmt.Println("PASS: 0 invariant violations!")
}

func acceptOffer(ctx context.Context, client *http.Client, baseURL, riderID, offerID, token string, chaos bool) (bool, bool) {
	url := baseURL + "/api/riders/" + riderID + "/offers/" + offerID + "/accept"
	if !chaos {
		st, _, err := doReq(ctx, client, http.MethodPost, url, token, "", "")
		return err == nil && st == http.StatusOK, false
	}
	var wg sync.WaitGroup
	var wins atomic.Int32
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, _, err := doReq(ctx, client, http.MethodPost, url, token, "", "")
			if err == nil && st == http.StatusOK {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	return wins.Load() > 0, wins.Load() > 1
}

func watchSSE(ctx context.Context, baseURL, orderID, token string) (int64, int64, bool) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/orders/"+orderID+"/track", nil)
	if err != nil {
		return 0, 0, false
	}
	req.Header.Set("Authorization", "Bearer "+token)
	sseClient := &http.Client{Timeout: 0}
	resp, err := sseClient.Do(req)
	if err != nil {
		return 0, 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, false
	}
	var (
		snaps, evs  int64
		snapLatency time.Duration
		terminal    bool
	)
	br := bufio.NewReader(resp.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			break
		}
		if strings.HasPrefix(line, "event: snapshot") {
			if snaps == 0 {
				snapLatency = time.Since(start)
			}
			snaps++
		} else if strings.HasPrefix(line, "event: status_update") || strings.HasPrefix(line, "event: location_update") {
			evs++
		} else if snaps == 1 && evs == 0 && strings.HasPrefix(line, "data:") && (strings.Contains(line, `"status":"DELIVERED"`) || strings.Contains(line, `"status":"CANCELLED"`)) {
			terminal = true
		}
	}
	return snaps, evs, snaps >= 1 && snapLatency < 2*time.Second && (evs >= 1 || terminal)
}

func checkSQLInvariants(dbURL string, riderIDs, orderIDs []string, orderSet map[string]struct{}) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return 0, err
	}
	defer pool.Close()

	violations := 0

	// Invariant 1: zero orders with >1 ACCEPTED offer.
	var doubleAssigned int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE status = 'ACCEPTED' GROUP BY order_id HAVING count(*) > 1
		) t
	`).Scan(&doubleAssigned); err != nil {
		return 0, err
	}
	if doubleAssigned > 0 {
		fmt.Printf("VIOLATION: %d orders with >1 ACCEPTED offer\n", doubleAssigned)
		violations += doubleAssigned
	}

	// Invariant 2: 0 <= active_count <= capacity and matches real READY/PICKED_UP assignments for this run's riders.
	var badRiders int
	if len(riderIDs) > 0 {
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM riders r
			WHERE r.id = ANY($1::uuid[])
			  AND (
			      r.active_count < 0
			      OR r.active_count > r.capacity
			      OR r.active_count <> (
			          SELECT count(*) FROM orders o
			          WHERE o.assigned_rider_id = r.id AND o.status IN ('READY', 'PICKED_UP')
			      )
			  )
		`, riderIDs).Scan(&badRiders); err != nil {
			return 0, err
		}
		if badRiders > 0 {
			fmt.Printf("VIOLATION: %d riders with inconsistent active_count/capacity\n", badRiders)
			violations += badRiders
		}
	}

	// Invariant 3: zero orphaned READY unassigned orders from this sim run.
	var orphans int
	if len(orderIDs) > 0 {
		if err := pool.QueryRow(ctx, `
			SELECT count(*) FROM orders
			WHERE id = ANY($1::uuid[]) AND status = 'READY' AND assigned_rider_id IS NULL
		`, orderIDs).Scan(&orphans); err != nil {
			return 0, err
		}
		if orphans > 0 {
			fmt.Printf("VIOLATION: %d orphaned READY unassigned orders remaining after drain\n", orphans)
			violations += orphans
		}
	}

	// Invariant 4: zero illegal (from_status, to_status) transitions in order_events.
	rows, err := pool.Query(ctx, `
		SELECT order_id::text, COALESCE(from_status, ''), to_status, reason FROM order_events
		WHERE order_id = ANY($1::uuid[])
	`, orderIDs)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var oid, from, to, reason string
		if err := rows.Scan(&oid, &from, &to, &reason); err != nil {
			return 0, err
		}
		if _, ok := orderSet[oid]; !ok {
			continue
		}
		if !isLegalEvent(from, to, reason) {
			fmt.Printf("VIOLATION: illegal event on %s: %q -> %q (%s)\n", oid, from, to, reason)
			violations++
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	// Dispatch latency percentiles (ready_at -> assigned_at).
	lRows, err := pool.Query(ctx, `
		SELECT EXTRACT(EPOCH FROM (assigned_at - ready_at)) * 1000.0
		FROM orders
		WHERE id = ANY($1::uuid[]) AND ready_at IS NOT NULL AND assigned_at IS NOT NULL
	`, orderIDs)
	if err == nil {
		defer lRows.Close()
		var latencies []float64
		for lRows.Next() {
			var ms float64
			if err := lRows.Scan(&ms); err == nil {
				latencies = append(latencies, ms)
			}
		}
		if err := lRows.Err(); err != nil {
			return 0, err
		}
		sort.Float64s(latencies)
		if len(latencies) > 0 {
			fmt.Printf("Dispatch latency (ready_at -> assigned_at, n=%d): p50=%.0fms p95=%.0fms p99=%.0fms max=%.0fms\n",
				len(latencies),
				percentile(latencies, 0.50),
				percentile(latencies, 0.95),
				percentile(latencies, 0.99),
				latencies[len(latencies)-1],
			)
		}
	}
	return violations, nil
}

func isLegalEvent(from, to, reason string) bool {
	switch {
	case from == "" && to == "PLACED":
		return true
	case from == "PLACED" && to == "ACCEPTED" && reason == "PAYMENT_SUCCEEDED":
		return true
	case from == "ACCEPTED" && to == "READY":
		return true
	case from == "READY" && to == "READY" && reason == "RIDER_ASSIGNED":
		return true
	case from == "READY" && to == "PICKED_UP":
		return true
	case from == "PICKED_UP" && to == "DELIVERED":
		return true
	case (from == "PLACED" || from == "ACCEPTED" || from == "READY") && to == "CANCELLED":
		return true
	default:
		return false
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func doReq(ctx context.Context, client *http.Client, method, url, token, idemKey, body string) (int, []byte, error) {
	var r io.Reader
	if body != "" {
		r = bytes.NewBufferString(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, r)
	if err != nil {
		return 0, nil, err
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
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

func doWebhook(ctx context.Context, client *http.Client, url, sig, rawBody string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(rawBody))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

func signWebhook(secret string, ts int64, rawBody string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10) + "." + rawBody))
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
