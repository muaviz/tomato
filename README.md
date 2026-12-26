# Tomato Live

Backend for real-time order dispatch, high-frequency rider location ingestion, live SSE tracking with ETA, signed payment webhooks, and grounded AI order support. Built in Go for 50,000 orders/day in one city and tested against **100 riders / 300 orders in 2 minutes** with **zero double assignment**.

## Quick Start (Local Docker Compose)

```bash
cp .env.example .env
# Edit .env: set a random 32+ byte JWT_SECRET and a distinct PAYMENT_WEBHOOK_SECRET
docker compose up -d db redis
go run ./cmd/server
```

Open interactive OpenAPI 3.1 docs at [http://localhost:8080/docs](http://localhost:8080/docs) (spec at `/openapi.json`).

Or run the full stack inside Docker:

```bash
docker compose up --build
```

## Environment Variables (`.env.example`)

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `PORT` | No | `8080` | HTTP listen port |
| `DATABASE_URL` | **Yes** | — | PostgreSQL URL (`-pooler` Neon URL in prod) |
| `REDIS_URL` | **Yes** | — | Redis URL (`rediss://` Upstash URL in prod) |
| `JWT_SECRET` | **Yes** | — | HS256 signing key (min 32 bytes, **distinct** from webhook secret) |
| `PAYMENT_WEBHOOK_SECRET` | **Yes** | — | HMAC-SHA256 webhook secret (`whsec_aiopen_r2_test` on grading deploy) |
| `ENABLE_EVAL_HOOKS` | No | `false` | Enables `POST /api/eval/actors` (`404` when `false`) |
| `GEMINI_API_KEY` | No | `""` | Gemini REST key (`x-goog-api-key`); falls back deterministically when unset |
| `GEMINI_MODEL` | No | `gemini-3.5-flash-lite` | Gemini model ID |
| `DISPATCH_IDLE_INTERVAL` | No | `60s` | Sweeper DB backoff when idle (`5s` locally, `60s` on Neon) |

## Test Logins & Actor Creation

Use the public registration/login endpoints or (when `ENABLE_EVAL_HOOKS=true`) the eval hook:

```bash
# Register a customer
curl -X POST http://localhost:8080/api/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"password123","role":"customer","name":"Alice"}'

# Log in
curl -X POST http://localhost:8080/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"password123"}'

# Create eval actors (riders start offline until their first location ping)
curl -X POST http://localhost:8080/api/eval/actors \
  -H 'Content-Type: application/json' \
  -d '{"riders":5,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
```

*(Note: `POST /api/orders` trusts the explicit `total` when provided so tax/delivery fees are supported; a production deployment would recompute pricing from a menu table.)*

## Payment Webhook Replay Behavior

`POST /api/payments/webhook` verifies `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` over the exact raw request bytes before JSON parsing:

- **Stale timestamp (`abs(now - t) > 300s`) or invalid signature**: rejected with **`401 Unauthorized`** (`WEBHOOK_TIMESTAMP_EXPIRED` / `INVALID_SIGNATURE`).
- **Duplicate valid fresh event `id`**: deduplicated via `payment_events(event_id PRIMARY KEY)` and returns **`200 OK`** (`{"ok":true,"duplicate":true}`) as an idempotent no-op, even after the order has already moved past `ACCEPTED`.
- **Amount mismatch** (`data.amount != order.total`): rejected with **`409 PAYMENT_AMOUNT_MISMATCH`**.
- **Non-`PLACED` order with a brand-new event `id`**: rejected with **`409 CONFLICT`**.

## Feature Status

| Area | Status | Notes |
| --- | --- | --- |
| M1 Auth & roles | Done | HS256 JWT (`customer`/`restaurant`/`rider`/`admin`), bcrypt, consistent `{"error":{...}}` envelope, `/docs` OpenAPI 3.1 |
| M2 State machine & idempotency | Done | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + cancel rules; atomic `Idempotency-Key` |
| M3 Rider locations | Done | 5-command Redis pipeline (`GEOADD` + `60s` TTL), `GEOSEARCH` + atomic Lua stale prune, zero Postgres writes per ping |
| M4 Async dispatch | Done | Postgres `FOR UPDATE SKIP LOCKED` queue, `3→8→20 km` expansion, 30s lazy+sweeper expiry, single-source-of-truth locking |
| M5 Live tracking & ETA | Done | SSE `/api/orders/{id}/track`, ref-counted single-owner Redis Pub/Sub hub, in-memory Haversine ETA, `15s : ping` |
| M6 Payment webhook | Done | Raw-body HMAC-SHA256, constant-time compare, `300s` replay window, DB dedupe, exact decimal cents |
| M7 AI support | Done | 2-turn Gemini REST (`x-goog-api-key`, `get_order_status`), `thoughtSignature` echo, grounding guard, deterministic fallback |
| G1 Concurrency race tests | Done | `go test -race ./...` covers 10-way double accept, capacity-2 race, late accept, idempotent create race |
| G2 Load simulator | Done | `cmd/sim` (100 riders / 300 orders / 2 min + chaos double-accept + SSE watchers + SQL invariants) |
| Bonus: Rate limiting / Surge / Batching | Done | Redis actor-keyed limiter (fail-open, `429` + `Retry-After`), surge radius/scoring + `GET /api/stats`, 2-order route batching (`READY`/`PICKED_UP` anchors) |

## Verification Commands

```bash
# Full race-detector integration test suite (requires Postgres + Redis)
go test -race -v ./...

# Build server and simulator binaries
go build -o /dev/null ./cmd/server
go build -o /dev/null ./cmd/sim

# Run 100-rider / 300-order / 2-minute load simulator + SQL invariant checks
go run ./cmd/sim \
  -base http://localhost:8080 \
  -riders 100 \
  -orders 300 \
  -duration 2m \
  -capacity 2 \
  -chaos-double-accept \
  -webhook-secret "$PAYMENT_WEBHOOK_SECRET" \
  -db-url "$DATABASE_URL"
```

## AI Usage Log

- **Planning & Architecture**: Used Antigravity (AI coding assistant) to review the brief, lock trade-offs, design the Postgres lock hierarchy, Redis key schema, and SSE multiplexing hub.
- **Implementation & Reviews**: Built phase-by-phase (Phases 0–7) with real Postgres 17 + Redis 7 integration tests (`-race`) and full code reviews catching subtle issues (e.g., Neon PgBouncer `QueryExecModeExec`, cold-Redis `Eval` for pipelined Lua pruning, Gemini 3 `thoughtSignature` echoing, stale-snapshot grounding race, and post-commit `context.WithoutCancel`).
- **Verification**: All tests, race checks, simulator invariants, and final architectural explanations are verified locally against real databases before submission.
