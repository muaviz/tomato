package payments

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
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
	"github.com/muaviz/tomato/internal/money"
	"github.com/muaviz/tomato/internal/orders"
)

type WebhookHandler struct {
	pool           *pgxpool.Pool
	secret         []byte
	tolerance      time.Duration
	onStatusChange func(ctx context.Context, ev orders.StatusEvent)
}

func NewWebhookHandler(pool *pgxpool.Pool, secret string, tolerance time.Duration, onStatusChange func(ctx context.Context, ev orders.StatusEvent)) *WebhookHandler {
	return &WebhookHandler{
		pool:           pool,
		secret:         []byte(secret),
		tolerance:      tolerance,
		onStatusChange: onStatusChange,
	}
}

func (h *WebhookHandler) SetOnStatusChange(fn func(ctx context.Context, ev orders.StatusEvent)) {
	h.onStatusChange = fn
}

type webhookPayload struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		OrderID string       `json:"order_id"`
		Amount  json.RawMessage `json:"amount"`
	} `json:"data"`
}

func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			apierr.WriteJSON(w, apierr.New(http.StatusRequestEntityTooLarge, apierr.CodePayloadTooLarge, "request body exceeds 1 MiB limit"))
			return
		}
		apierr.WriteJSON(w, apierr.BadRequest("failed to read request body"))
		return
	}

	ts, sigBytes, err := parseSignatureHeader(r.Header.Get("X-Signature"))
	if err != nil {
		apierr.WriteJSON(w, apierr.InvalidSignature(err.Error()))
		return
	}

	now := time.Now().Unix()
	if ts <= 0 || absDiff(now, ts) > int64(h.tolerance.Seconds()) {
		apierr.WriteJSON(w, apierr.WebhookExpired("webhook timestamp is outside the allowed tolerance window"))
		return
	}

	mac := hmac.New(sha256.New, h.secret)
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	if !hmac.Equal(mac.Sum(nil), sigBytes) {
		apierr.WriteJSON(w, apierr.InvalidSignature("invalid webhook signature"))
		return
	}

	var payload webhookPayload
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		apierr.WriteJSON(w, apierr.BadRequest("invalid JSON payload"))
		return
	}

	eventID := strings.TrimSpace(payload.ID)
	if eventID == "" || len(eventID) > 255 {
		apierr.WriteJSON(w, apierr.BadRequest("event id must be 1..255 characters"))
		return
	}
	if payload.Type != "payment.succeeded" {
		writeOK(w, map[string]any{"ok": true, "ignored": true})
		return
	}

	orderID, err := uuid.Parse(strings.TrimSpace(payload.Data.OrderID))
	if err != nil {
		apierr.WriteJSON(w, apierr.BadRequest("data.order_id must be a valid UUID"))
		return
	}
	var amount money.Amount
	if err := json.Unmarshal(payload.Data.Amount, &amount); err != nil || amount.Cents <= 0 {
		apierr.WriteJSON(w, apierr.BadRequest("data.amount must be a positive decimal with at most 2 decimal places"))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to start transaction"))
		return
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock orders FIRST (global lock order: orders -> payment_events) so missing orders return 404 instead of FK 23503.
	var (
		status     string
		totalCents int64
	)
	err = tx.QueryRow(ctx,
		`SELECT status, ROUND(total * 100)::BIGINT FROM orders WHERE id = $1 FOR UPDATE`,
		orderID,
	).Scan(&status, &totalCents)
	if errors.Is(err, pgx.ErrNoRows) {
		apierr.WriteJSON(w, apierr.NotFound("order not found"))
		return
	}
	if err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to load order"))
		return
	}

	// Deduplicate valid fresh event IDs idempotently even if the order has already progressed past PLACED.
	var inserted string
	err = tx.QueryRow(ctx, `
		INSERT INTO payment_events (event_id, order_id, event_type, amount)
		VALUES ($1, $2, $3, ($4::NUMERIC / 100.0))
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id
	`, eventID, orderID, payload.Type, amount.Cents).Scan(&inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			apierr.WriteJSON(w, apierr.Internal("failed to commit duplicate event"))
			return
		}
		writeOK(w, map[string]any{"ok": true, "duplicate": true})
		return
	}
	if err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to record payment event"))
		return
	}

	if amount.Cents != totalCents {
		apierr.WriteJSON(w, apierr.PaymentAmountMismatch("payment amount does not match order total"))
		return
	}
	if status != orders.StatusPlaced {
		apierr.WriteJSON(w, apierr.Conflict("order is not in PLACED status"))
		return
	}

	if _, err := tx.Exec(ctx,
		`UPDATE orders SET status = $2, accepted_at = NOW(), updated_at = NOW() WHERE id = $1`,
		orderID, orders.StatusAccepted,
	); err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to accept order"))
		return
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, $2, $3, NULL, 'system', 'PAYMENT_SUCCEEDED')
	`, orderID, orders.StatusPlaced, orders.StatusAccepted); err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to record order event"))
		return
	}
	if err := tx.Commit(ctx); err != nil {
		apierr.WriteJSON(w, apierr.Internal("failed to commit payment acceptance"))
		return
	}

	if h.onStatusChange != nil {
		postCtx, postCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
		defer postCancel()
		h.onStatusChange(postCtx, orders.StatusEvent{
			OrderID: orderID.String(),
			Status:  orders.StatusAccepted,
			TS:      time.Now().UTC(),
		})
	}
	writeOK(w, map[string]any{"ok": true, "order_id": orderID.String(), "status": orders.StatusAccepted})
}

func RegisterOpenAPI(api huma.API) {
	oapi := api.OpenAPI()
	if oapi.Paths == nil {
		oapi.Paths = map[string]*huma.PathItem{}
	}
	oapi.Paths["/api/payments/webhook"] = &huma.PathItem{
		Post: &huma.Operation{
			OperationID: "payments-webhook",
			Summary:     "Verified payment webhook (raw-body HMAC-SHA256)",
			Description: "Requires X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw body>')>. Stale timestamps (>300s) and invalid signatures return 401. Duplicate valid event IDs return 200 idempotently.",
			Tags:        []string{"Payments"},
			Parameters: []*huma.Param{
				{
					Name:        "X-Signature",
					In:          "header",
					Required:    true,
					Description: "t=<unix seconds>,v1=<hex HMAC-SHA256>",
					Schema:      &huma.Schema{Type: huma.TypeString},
				},
			},
			RequestBody: &huma.RequestBody{
				Required: true,
				Content: map[string]*huma.MediaType{
					"application/json": {
						Schema: &huma.Schema{
							Type:     huma.TypeObject,
							Required: []string{"id", "type", "data"},
							Properties: map[string]*huma.Schema{
								"id":   {Type: huma.TypeString},
								"type": {Type: huma.TypeString, Examples: []any{"payment.succeeded"}},
								"data": {
									Type:     huma.TypeObject,
									Required: []string{"order_id", "amount"},
									Properties: map[string]*huma.Schema{
										"order_id": {Type: huma.TypeString, Format: "uuid"},
										"amount":   {AnyOf: []*huma.Schema{{Type: huma.TypeNumber}, {Type: huma.TypeString}}},
									},
								},
							},
						},
					},
				},
			},
			Responses: map[string]*huma.Response{
				"200": {Description: "Processed, duplicate (idempotent no-op), or ignored event type"},
				"400": {Description: "Malformed payload"},
				"401": {Description: "Invalid signature or expired timestamp"},
				"404": {Description: "Order not found"},
				"409": {Description: "Amount mismatch or order not in PLACED status"},
			},
		},
	}
}

func parseSignatureHeader(header string) (int64, []byte, error) {
	if strings.TrimSpace(header) == "" {
		return 0, nil, errors.New("missing X-Signature header")
	}
	var (
		hasT, hasV1 bool
		ts          int64
		sig         []byte
	)
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return 0, nil, errors.New("malformed X-Signature header")
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch k {
		case "t":
			if hasT {
				return 0, nil, errors.New("duplicate timestamp in X-Signature")
			}
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil || parsed <= 0 {
				return 0, nil, errors.New("invalid timestamp in X-Signature")
			}
			ts = parsed
			hasT = true
		case "v1":
			if hasV1 {
				return 0, nil, errors.New("duplicate v1 signature in X-Signature")
			}
			if len(v) != 64 {
				return 0, nil, errors.New("invalid v1 signature length")
			}
			decoded, err := hex.DecodeString(v)
			if err != nil {
				return 0, nil, errors.New("invalid hex in v1 signature")
			}
			sig = decoded
			hasV1 = true
		}
	}
	if !hasT || !hasV1 {
		return 0, nil, errors.New("X-Signature must contain t and v1")
	}
	return ts, sig, nil
}

func absDiff(a, b int64) int64 {
	if a >= b {
		return a - b
	}
	if a == math.MinInt64 {
		return math.MaxInt64
	}
	return b - a
}

func writeOK(w http.ResponseWriter, body map[string]any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}
