# Architecture — Tomato Live

Single static Go binary (`go 1.26.10` due to `huma/v2@v2.41.0`) running the HTTP API, 4 async dispatch workers, and an adaptive offer-expiry sweeper as goroutines. **PostgreSQL 17** is the single source of truth for durability, state transitions, payments, and rider assignment. **Redis 7** handles ephemeral 5-second rider locations, online TTLs, active-order lookup, and SSE Pub/Sub fan-out.

## System Topology

```mermaid
flowchart LR
    Client["Clients / Grader / Sim"] --> API["Go Binary (Render Web Service)<br/>chi v5 + huma v2 (/docs)"]
    API -->|"pgxpool (QueryExecModeExec)"| PG["PostgreSQL 17 (Neon -pooler)<br/>Source of Truth + SKIP LOCKED Queue"]
    API -->|"Pipeline (GEOADD/SET/HSET)"| Redis["Redis 7 (Upstash rediss://)<br/>GEO + 60s TTL + Pub/Sub"]
    API -.->|"non-blocking wake chan"| Workers["Dispatch Workers (x4) + Sweeper<br/>(same binary)"]
    Workers -->|"Short TX + SKIP LOCKED"| PG
    Workers -->|"GEOSEARCH + MGET + Lua ZREM"| Redis
    Workers -->|"PUBLISH order:{id}:events"| Redis
    Redis -->|"Ref-counted SUBSCRIBE hub"| SSE["GET /api/orders/{id}/track (SSE)"]
    API -->|"x-goog-api-key REST + fallback"| Gemini["Gemini REST API"]
```

## Dispatch & Accept Sequence

```mermaid
sequenceDiagram
    participant R as Restaurant
    participant API as Order API
    participant PG as Postgres (SoT)
    participant W as Dispatch Worker
    participant RD as Redis GEO
    participant D as Rider
    participant SSE as SSE Tracker

    R->>API: POST /api/orders/{id}/status (READY)
    API->>PG: TX: UPDATE orders + INSERT dispatch_jobs
    API-->>W: wake workerCh (non-blocking)
    W->>PG: TX1: Claim job (FOR UPDATE SKIP LOCKED, lease 15s)
    W->>RD: GEOSEARCH (3→8→20km) + MGET online + Lua prune
    W->>PG: TX2: Lock order → rider, INSERT dispatch_offers (30s DB NOW())
    D->>API: POST /api/riders/{id}/offers/{offerId}/accept
    API->>PG: TX: Lock order → offer → rider (check NOW(), active_count < capacity)
    PG-->>API: COMMIT (assigned_rider_id set, status stays READY)
    API->>RD: SADD rider:active_orders:{id} + PUBLISH status_update
    RD-->>SSE: Push status_update + live ETA
```

## Data Model

### PostgreSQL (`migrations/001_init.sql`)
- **`users`**: `id` (UUID PK), `email` (UNIQUE nullable for eval actors), `password_hash`, `role` (`customer|restaurant|rider|admin`), `name`.
- **`restaurants`**: `id` (PK), `owner_id` (FK `users`), `lat`, `lng` (`CHECK` bounds).
- **`riders`**: `id` (PK), `user_id` (UNIQUE FK `users`), `capacity` (`1..100`), `active_count` (`CHECK 0 <= active_count <= capacity`).
- **`orders`**: `id` (PK), `customer_id`, `restaurant_id`, `assigned_rider_id` (nullable), `status` (`PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED`), `total` (`NUMERIC(12,2) > 0`), `items` (`JSONB`), pickup/dropoff coords, lifecycle timestamps. Partial indexes on active rider orders and `READY` unassigned orders.
- **`order_idempotency`**: PK `(customer_id, key)`, `request_hash`, `order_id`, `status_code`, `response_body`.
- **`order_events`**: append-only audit log `(order_id, from_status, to_status, actor_id, actor_role, reason)`.
- **`payment_events`**: PK `event_id` (dedupe), `order_id` (FK `orders`), `event_type`, `amount NUMERIC(12,2)`.
- **`dispatch_offers`**: `id` (PK), `order_id`, `rider_id`, `status` (`PENDING|ACCEPTED|EXPIRED|CANCELLED`), `expires_at`.
  - Partial unique index `uq_dispatch_offers_one_pending` on `(order_id) WHERE status = 'PENDING'`
  - Partial unique index `uq_dispatch_offers_one_accepted` on `(order_id) WHERE status = 'ACCEPTED'`
- **`dispatch_jobs`**: PK `order_id`, `attempt_count`, `radius_stage`, `tried_rider_ids UUID[]`, `next_attempt_at`, `locked_until`.

### Redis (Ephemeral)
| Key / Channel | Type | TTL | Purpose |
| --- | --- | --- | --- |
| `riders:geo` | GEO (ZSET) | none | Member `<rider_uuid>`, `(lng, lat)` order |
| `rider:online:{id}` | String | `60s` | Auto-expires silent riders |
| `rider:pos:{id}` | Hash (`lat,lng,ts`) | `60s` | O(1) snapshot/ETA/AI lookup |
| `rider:active_orders:{id}` | Set | `24h` | Rebuilt from Postgres at startup; zero-DB fan-out on pings |
| `order:{id}:events` | Pub/Sub | — | Live `status_update` / `location_update` frames |

## Walkthrough Answers

### 1. How do we prevent double assignment and over-capacity?
PostgreSQL is the single source of truth — we never rely on Redis-only locks. Every write follows one global deadlock-free lock order: **`orders → dispatch_offers → riders → dispatch_jobs`**. On accept (`POST /api/riders/{id}/offers/{offerId}/accept`), a single transaction locks the `orders` row (`FOR UPDATE`), verifies `status = 'READY' AND assigned_rider_id IS NULL`, locks the `dispatch_offers` row, and executes a conditional update on `riders`: `UPDATE riders SET active_count = active_count + 1 WHERE id = $1 AND active_count < capacity`. Two database constraints physically backstop the code: a partial unique index `uq_dispatch_offers_one_accepted` on `dispatch_offers(order_id) WHERE status = 'ACCEPTED'` and `CHECK (active_count >= 0 AND active_count <= capacity)`.

### 2. What happens when a rider accepts after the 30-second timeout?
All expiry checks use PostgreSQL's `NOW()` clock (never the app clock). Even before the 1-second background sweeper wakes, `AcceptOffer` performs **lazy expiry**: inside the locked transaction it checks `expires_at <= NOW()`. If expired, it marks the offer `EXPIRED`, upserts `dispatch_jobs(next_attempt_at = NOW(), locked_until = NULL)` if the order is still `READY` and unassigned, **commits**, wakes the dispatch workers to immediately offer the next rider, and returns **`409 OFFER_EXPIRED`**. Expired offers are also filtered out of `GET /api/riders/{id}/offers`.

### 3. How do 5-second rider location writes scale?
Every ping runs in **one Redis pipeline (5 commands, 0 Postgres writes)**: `GEOADD riders:geo`, `SET rider:online:{id} 1 EX 60`, `HSET rider:pos:{id}`, `EXPIRE rider:pos:{id} 60`, and `SMEMBERS rider:active_orders:{id}`. If the rider carries active orders, one follow-up pipeline publishes slim `{rider_id, lat, lng, ts}` JSON to `order:{id}:events`; open SSE streams recompute Haversine ETA **in-memory** with zero DB/Redis calls. Because Redis GEO sets lack per-member TTLs, `FindNearbyOnline` runs `GEOSEARCH` (growing `COUNT 50→150→500`), pipelines `MGET rider:online:{id}`, and atomically prunes expired members with an inline Lua `EXISTS==0 → ZREM` script (safe against concurrent pings and cold Redis restarts).

## Key Trade-offs
- **Postgres `SKIP LOCKED` queue vs. Redis Streams**: Protects Upstash's 500k commands/month free-tier budget (zero idle Redis polling) and makes enqueueing a dispatch job **atomic** with transitioning `orders` to `READY` in the same DB transaction.
- **SSE + single-owner ref-counted Hub vs. WebSockets**: One-way live tracking needs no bidirectional framing, works directly over HTTP/2 and standard Render proxies, and opens at most one Redis `SUBSCRIBE` per watched order regardless of client count.
- **Single binary vs. separate worker service**: Fits Render's free tier (1 web service, 750 hrs/mo) while preserving strict async separation between HTTP handlers and background dispatch goroutines.
- **Structured JSON grounding + deterministic fallback for AI support**: Echoes Gemini 3 `thoughtSignature` across the 2-turn `get_order_status` tool call and validates `reported_status` / `reported_delay_reason` against the fresh tool snapshot, falling back cleanly if the key is missing, rate-limited, or hallucinating.
