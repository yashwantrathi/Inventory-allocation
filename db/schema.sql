CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    node_type TEXT NOT NULL CHECK (node_type IN ('WAREHOUSE', 'STORE')),
    lat DOUBLE PRECISION NOT NULL,
    lon DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory_nodes (
    sku_id TEXT NOT NULL,
    node_id TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    on_hand_initial INTEGER NOT NULL CHECK (on_hand_initial >= 0),
    safety_stock INTEGER NOT NULL CHECK (safety_stock >= 0),
    initial_sellable INTEGER NOT NULL CHECK (
        initial_sellable >= 0 AND initial_sellable = GREATEST(0, on_hand_initial - safety_stock)
    ),
    shard_count INTEGER NOT NULL CHECK (shard_count >= 1 AND shard_count <= 64),
    PRIMARY KEY (sku_id, node_id)
);

CREATE TABLE IF NOT EXISTS inventory_shards (
    sku_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    shard_id INTEGER NOT NULL CHECK (shard_id >= 0),
    initial_sellable INTEGER NOT NULL CHECK (initial_sellable >= 0),
    available INTEGER NOT NULL CHECK (available >= 0),
    reserved INTEGER NOT NULL CHECK (reserved >= 0),
    sold INTEGER NOT NULL CHECK (sold >= 0),
    PRIMARY KEY (sku_id, node_id, shard_id),
    FOREIGN KEY (sku_id, node_id) REFERENCES inventory_nodes(sku_id, node_id) ON DELETE CASCADE,
    CONSTRAINT chk_inventory_conservation CHECK (available + reserved + sold = initial_sellable)
);

CREATE INDEX IF NOT EXISTS idx_inventory_shards_sku_node
    ON inventory_shards (sku_id, node_id)
    INCLUDE (available, reserved, sold, initial_sellable);

CREATE TABLE IF NOT EXISTS reservations (
    id UUID PRIMARY KEY,
    status TEXT NOT NULL CHECK (
        status IN ('ACTIVE', 'CHECKOUT_IN_PROGRESS', 'CONSUMED', 'RELEASED', 'EXPIRED')
    ),
    customer_lat DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    customer_lon DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_reservations_active_expiry
    ON reservations (expires_at)
    WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS reservation_lines (
    id BIGSERIAL PRIMARY KEY,
    reservation_id UUID NOT NULL REFERENCES reservations(id) ON DELETE CASCADE,
    sku_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    shard_id INTEGER NOT NULL,
    qty INTEGER NOT NULL CHECK (qty > 0),
    UNIQUE (reservation_id, sku_id, node_id, shard_id)
);

CREATE INDEX IF NOT EXISTS idx_reservation_lines_res_id
    ON reservation_lines (reservation_id);

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL UNIQUE REFERENCES reservations(id),
    status TEXT NOT NULL CHECK (
        status IN (
            'PAYMENT_PENDING',
            'PAYMENT_SUCCEEDED',
            'PAYMENT_UNKNOWN',
            'PAYMENT_DECLINED',
            'CONFIRMED',
            'FAILED'
        )
    ),
    amount_cents BIGINT NOT NULL CHECK (amount_cents >= 0),
    card_token TEXT NOT NULL DEFAULT 'default',
    customer_lat DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    customer_lon DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    requested_items JSONB NOT NULL,
    payment_idempotency_key TEXT NOT NULL UNIQUE,
    payment_tx_id TEXT,
    payment_error TEXT,
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    next_reconcile_at TIMESTAMPTZ,
    reconcile_attempts INTEGER NOT NULL DEFAULT 0,
    allocation_explanation JSONB,
    idempotency_key TEXT,
    idempotency_method TEXT,
    idempotency_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_recoverable_lease
    ON orders (lease_expires_at)
    WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_SUCCEEDED');

CREATE INDEX IF NOT EXISTS idx_orders_reconcile
    ON orders (next_reconcile_at)
    WHERE status = 'PAYMENT_UNKNOWN';

CREATE TABLE IF NOT EXISTS allocations (
    id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    sku_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    shard_id INTEGER NOT NULL,
    qty INTEGER NOT NULL CHECK (qty > 0),
    distance_km DOUBLE PRECISION NOT NULL CHECK (distance_km >= 0),
    UNIQUE (order_id, sku_id, node_id, shard_id)
);

CREATE INDEX IF NOT EXISTS idx_allocations_order_id
    ON allocations (order_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT NOT NULL,
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    order_id UUID,
    status_code INTEGER,
    response_body JSONB,
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (idempotency_key, method, path)
);
