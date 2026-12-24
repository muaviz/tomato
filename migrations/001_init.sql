CREATE TABLE IF NOT EXISTS users (
    id            UUID PRIMARY KEY,
    email         TEXT UNIQUE,
    password_hash TEXT,
    role          TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name          TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS restaurants (
    id         UUID PRIMARY KEY,
    owner_id   UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name       TEXT NOT NULL,
    lat        DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng        DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_restaurants_owner_id ON restaurants(owner_id);

CREATE TABLE IF NOT EXISTS riders (
    id           UUID PRIMARY KEY,
    user_id      UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    capacity     INTEGER NOT NULL CHECK (capacity > 0 AND capacity <= 100),
    active_count INTEGER NOT NULL DEFAULT 0 CHECK (active_count >= 0 AND active_count <= capacity),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    id                UUID PRIMARY KEY,
    customer_id       UUID NOT NULL REFERENCES users(id),
    restaurant_id     UUID NOT NULL REFERENCES restaurants(id),
    assigned_rider_id UUID REFERENCES riders(id),
    status            TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    total             NUMERIC(12, 2) NOT NULL CHECK (total > 0),
    items             JSONB NOT NULL DEFAULT '[]'::jsonb,
    pickup_lat        DOUBLE PRECISION NOT NULL CHECK (pickup_lat BETWEEN -90 AND 90),
    pickup_lng        DOUBLE PRECISION NOT NULL CHECK (pickup_lng BETWEEN -180 AND 180),
    dropoff_lat       DOUBLE PRECISION NOT NULL CHECK (dropoff_lat BETWEEN -90 AND 90),
    dropoff_lng       DOUBLE PRECISION NOT NULL CHECK (dropoff_lng BETWEEN -180 AND 180),
    address           TEXT NOT NULL DEFAULT '',
    placed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    accepted_at       TIMESTAMPTZ,
    ready_at          TIMESTAMPTZ,
    assigned_at       TIMESTAMPTZ,
    picked_up_at      TIMESTAMPTZ,
    delivered_at      TIMESTAMPTZ,
    cancelled_at      TIMESTAMPTZ,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant_id ON orders(restaurant_id);
CREATE INDEX IF NOT EXISTS idx_orders_rider_active
    ON orders(assigned_rider_id)
    WHERE assigned_rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP');
CREATE INDEX IF NOT EXISTS idx_orders_ready_unassigned
    ON orders(ready_at)
    WHERE status = 'READY' AND assigned_rider_id IS NULL;

CREATE TABLE IF NOT EXISTS order_idempotency (
    customer_id   UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    order_id      UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    status_code   INTEGER NOT NULL,
    response_body JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (customer_id, key)
);

CREATE TABLE IF NOT EXISTS order_events (
    id          BIGSERIAL PRIMARY KEY,
    order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    from_status TEXT,
    to_status   TEXT NOT NULL,
    actor_id    UUID,
    actor_role  TEXT NOT NULL,
    reason      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_order_events_order_created ON order_events(order_id, created_at);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id    TEXT PRIMARY KEY,
    order_id    UUID NOT NULL REFERENCES orders(id),
    event_type  TEXT NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_payment_events_order_id ON payment_events(order_id);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id          UUID PRIMARY KEY,
    order_id    UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id    UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status      TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'EXPIRED', 'CANCELLED')),
    expires_at  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_pending
    ON dispatch_offers(order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_accepted
    ON dispatch_offers(order_id) WHERE status = 'ACCEPTED';
CREATE INDEX IF NOT EXISTS idx_dispatch_offers_rider_pending
    ON dispatch_offers(rider_id, expires_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_dispatch_offers_pending_expiry
    ON dispatch_offers(expires_at, order_id) WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    order_id        UUID PRIMARY KEY REFERENCES orders(id) ON DELETE CASCADE,
    attempt_count   INTEGER NOT NULL DEFAULT 0,
    radius_stage    INTEGER NOT NULL DEFAULT 0,
    tried_rider_ids UUID[] NOT NULL DEFAULT '{}'::uuid[],
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until    TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_dispatch_jobs_all_next
    ON dispatch_jobs(next_attempt_at);
