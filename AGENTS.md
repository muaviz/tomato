# AGENTS.md — Tomato Live

Project rules and invariants for coding agents working in this repo. Keep this file short and update the `Project Stack` section once locked.

## Project Goal
Backend for **Tomato Live**: order dispatch and live tracking designed for 50k orders/day in one city and graded against **100 riders / 300 orders in 2 minutes** with **zero double assignment**.

## Project Stack (LOCKED)
- Runtime / Framework: **Go 1.26** (`1.26.10` in `go.mod` for `huma/v2@v2.41.0`) + `chi` + `huma/v2` (auto OpenAPI 3.1 at `/docs`; mount raw-body payment webhook and SSE `/track` directly on `chi` and register their OpenAPI docs in `huma`)
- Primary DB (source of truth): **PostgreSQL** via `pgx/v5` (embedded `.sql` migrations via `embed.FS`, run on startup)
- Ephemeral store / GEO / Pub-Sub: **Redis** via `go-redis/v9`
- Async dispatch queue & 30s expiry sweeper: **PostgreSQL (`FOR UPDATE SKIP LOCKED`)** + in-process Go channel wake-up (zero idle Redis polling to protect Upstash free-tier 500k commands/mo, and atomic enqueue with `READY` commit!)
- Auth: JWT (HS256 via `golang-jwt/jwt/v5`, `JWT_SECRET` env var — never reuse `PAYMENT_WEBHOOK_SECRET`), bcrypt passwords for `/api/auth/register` & `/api/auth/login`
- Deploy target: **Render** free web service (single Go binary running API + worker goroutines) + **Neon** free Postgres + **Upstash** free Redis (works identically on local Docker Compose and Railway)
- Health checks: `/healthz` (process-only, no DB/Redis hit — safe for 10-min keepalive pings) and `/readyz` (pings Postgres + Redis)
- AI provider (M7): **Gemini REST API** via `net/http` (`GEMINI_API_KEY` env var — never hardcoded, never committed) + mandatory deterministic no-LLM fallback
- Repo: public GitHub repo `https://github.com/muaviz/tomato` (created `2026-12-24T09:18:39Z`, post-unlock)

## Locked Contract & Design Decisions
- **Money**: store `total` and webhook `data.amount` as exact decimal `NUMERIC(12, 2)`; compare with exact decimal equality.
- **State machine**: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` (+ `CANCELLED`). `PLACED → ACCEPTED` happens **only** via verified `payment.succeeded` webhook (`/status` manual skip returns `409`). Accepting a dispatch offer keeps `status = 'READY'` and sets `assigned_rider_id` + `assigned_at`. `CANCELLED` allowed from `PLACED`/`ACCEPTED` (customer, restaurant, admin) and `READY` pre-pickup (restaurant, admin), releasing rider capacity if assigned.
- **Idempotency**: `Idempotency-Key` required on `POST /api/orders` (`400` if missing), scoped per `(customer_id, key)`, replay original response on identical retry, `409` on payload mismatch.
- **Webhook replay**: invalid signature or `abs(now - t) > 300s` returns `401`. Duplicate valid fresh event `id` is deduplicated via Postgres `UNIQUE` and returns `200` (no double processing).
- **Eval actors**: riders created via `POST /api/eval/actors` start **offline** until their first `POST /api/riders/:id/location` ping.
- **Order payload**: `POST /api/orders` accepts `restaurant_id`, `dropoff: {lat, lng}`, optional `address`, optional `items: [{name, qty, price}]`, and `total` (computed from `items` if omitted; must be `> 0`).
- **Dispatch settings**: expanding radius `3 km → 8 km → 20 km` (growing `COUNT 50 → 150 → 500` nearest online riders), one active offer per order at a time, 30s offer TTL (DB `NOW()`), max 3 active pending offers per rider, 1s sweep when pending work exists, 2s retry when riders saturate (reset tried-rider list after exhausting all online riders).
- **Scope order**: 100 core pts + deploy + 300-order/100-rider simulator FIRST, then bonuses: (1) rate limiting (user/rider-keyed, safe for eval/webhook/pings), (2) surge-aware assignment, (3) 2-order route batching.

## Exact External & Eval Contracts (NEVER rename fields or paths)
1. **OpenAPI docs**: `GET /docs`
2. **Create order**: `POST /api/orders` with `Idempotency-Key` header (scoped per `(customer_id, key)`; identical retry replays original response; mismatched payload returns `409`).
3. **Update order status**: `POST /api/orders/:id/status`
4. **Rider location ping**: `POST /api/riders/:id/location` (pings every ~5s; validate lat/lng bounds; rider must match JWT or be `admin`).
5. **List rider offers (eval hook)**: `GET /api/riders/:id/offers` → `{"offers": [{"offer_id", "order_id"}]}` (only active non-expired `PENDING` offers).
6. **Accept offer**: `POST /api/riders/:id/offers/:offerId/accept`
7. **Get order**: `GET /api/orders/:id` → JSON must include `id`, `status`, and `total`.
8. **Live tracking**: `GET /api/orders/:id/track` (SSE; emit immediate snapshot on connect + heartbeat comment every ~15s).
9. **AI support**: `POST /api/support/ask` (tool-calling grounded in real order data; never invent a status; include delay classification for ops).
10. **Eval actor creation (eval hook)**: `POST /api/eval/actors`
    - Request: `{"riders": n, "restaurants": n, "customers": n, "near": {"lat", "lng"}, "rider_capacity": 2}`
    - Response: `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`
    - Gate behind `ENABLE_EVAL_HOOKS=true`; return `404` when disabled.
11. **Payment webhook**: `POST /api/payments/webhook`
    - Body: `{"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}`
    - Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
    - Secret read from env var `PAYMENT_WEBHOOK_SECRET` (deployed grading value: `whsec_aiopen_r2_test`; never hardcode in source, never reuse for JWT signing).

## Hard Invariants (NEVER violate)
- **Async dispatch only**: Never run rider matching or offer creation inside an HTTP request handler. Enqueue a job (with a transactional outbox or reconciliation sweep for `READY` unassigned orders).
- **Single source of truth for assignment**: PostgreSQL prevents double assignment and over-capacity — never Redis-only locks. Lock rows in consistent order (`order → rider`), use conditional `UPDATE`s checking `status = 'READY'`, `assigned_rider_id IS NULL`, `offer.expires_at > NOW()` (always DB `NOW()`, never app clock), and `active_count < capacity`, plus a partial unique index on active assignments.
- **No `sleep(30)` in workers**: Offer expiry (30s) uses delayed jobs or a `next_attempt_at` sweeper.
- **Rider location scaling**: Write 5s pings to Redis GEO + per-rider TTL key (`EX 60`) or `last_seen` ZSET — never one Postgres `UPDATE` per ping. Remember Redis GEO sets have no per-member TTL, so always filter/prune offline riders.
- **Raw-body webhook verification**: Compute HMAC over exact raw request bytes before JSON parsing, compare in constant time, reject stale timestamps (`401`), deduplicate event `id` in Postgres (`UNIQUE`), and verify `data.amount` equals `order.total`.
- **Auth & IDOR safety**: Roles are `customer`, `restaurant`, `rider`, `admin` (JWT). Check resource ownership on every endpoint, including SSE `/track` and inside AI support tool calls.
- **Consistent error shape**: One error envelope across all endpoints (e.g. `{"error": {"code", "message", "details?"}}`).
- **Rate limiting safety (bonus)**: Key by authenticated user/rider ID, not raw client IP alone, and keep `/api/eval/*`, `/api/payments/webhook`, and rider location pings safe for the 100-rider / 300-order grader.
- **State machine purity**: Legal transitions only (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus defined cancellation rules). Reject illegal transitions with `409`.
- **Grounded AI**: Every status/ETA/reason returned by `/api/support/ask` must come directly from tool output, with a deterministic fallback if the LLM fails or is unconfigured.

## Testing & Verification Rules
- Test against **real PostgreSQL and Redis** (no SQLite/in-memory mocks for locking, GEO, TTLs, or pub/sub).
- Keep an invariant checker that verifies: zero double assignments, `0 <= active_count <= capacity`, no orphaned `READY` orders, and no illegal transitions.
- Target the grading simulator load: **100 riders, 300 orders in 2 minutes**.
- Fetch current library docs via `context7-mcp` before writing framework/SDK code.
- Keep `README.md` / `ARCHITECTURE.md` up to date on the 3 walkthrough questions: (1) preventing double assignment, (2) accept after 30s timeout, (3) scaling location writes.
