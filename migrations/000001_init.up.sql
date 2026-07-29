CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE TABLE products (
 id UUID PRIMARY KEY, sku VARCHAR(64) NOT NULL UNIQUE CHECK (btrim(sku) <> ''), name VARCHAR(255) NOT NULL CHECK (btrim(name) <> ''),
 description TEXT NOT NULL DEFAULT '', price BIGINT NOT NULL CHECK (price > 0), currency VARCHAR(3) NOT NULL CHECK (char_length(currency)=3),
 status VARCHAR(32) NOT NULL CHECK (status IN ('active','inactive')), version BIGINT NOT NULL DEFAULT 1,
 created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX products_status_idx ON products(status); CREATE INDEX products_created_at_idx ON products(created_at);
CREATE TABLE inventory (
 product_id UUID PRIMARY KEY REFERENCES products(id), available_quantity BIGINT NOT NULL CHECK (available_quantity >= 0),
 reserved_quantity BIGINT NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0), sold_quantity BIGINT NOT NULL DEFAULT 0 CHECK (sold_quantity >= 0),
 version BIGINT NOT NULL DEFAULT 1, updated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE orders (
 id UUID PRIMARY KEY, customer_id UUID NOT NULL, status VARCHAR(32) NOT NULL CHECK (status IN ('pending_payment','paid','payment_failed','cancelled','expired')),
 total_amount BIGINT NOT NULL CHECK (total_amount > 0), currency VARCHAR(3) NOT NULL, idempotency_key VARCHAR(255) NOT NULL,
 version BIGINT NOT NULL DEFAULT 1, created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL, UNIQUE(customer_id,idempotency_key)
);
CREATE INDEX orders_customer_idx ON orders(customer_id); CREATE INDEX orders_status_idx ON orders(status); CREATE INDEX orders_created_idx ON orders(created_at);
CREATE TABLE order_items (
 id UUID PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id), product_id UUID NOT NULL, sku VARCHAR(64) NOT NULL,
 product_name VARCHAR(255) NOT NULL, quantity BIGINT NOT NULL CHECK(quantity > 0), unit_price BIGINT NOT NULL CHECK(unit_price > 0),
 total_price BIGINT NOT NULL CHECK(total_price > 0), currency VARCHAR(3) NOT NULL, created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX order_items_order_idx ON order_items(order_id);
CREATE TABLE reservations (
 id UUID PRIMARY KEY, order_id UUID NOT NULL REFERENCES orders(id), product_id UUID NOT NULL REFERENCES products(id),
 quantity BIGINT NOT NULL CHECK(quantity > 0), status VARCHAR(32) NOT NULL CHECK(status IN ('active','confirmed','released','expired')),
 expires_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL, UNIQUE(order_id,product_id)
);
CREATE INDEX reservations_order_idx ON reservations(order_id); CREATE INDEX reservations_status_idx ON reservations(status);
CREATE INDEX reservations_expires_idx ON reservations(expires_at); CREATE INDEX reservations_expiration_idx ON reservations(status,expires_at);
CREATE TABLE payments (
 id UUID PRIMARY KEY, order_id UUID NOT NULL UNIQUE REFERENCES orders(id), status VARCHAR(32) NOT NULL CHECK(status IN ('pending','succeeded','failed')),
 amount BIGINT NOT NULL CHECK(amount > 0), currency VARCHAR(3) NOT NULL, provider_reference VARCHAR(255), created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE outbox_events (
 id UUID PRIMARY KEY, event_id UUID NOT NULL UNIQUE, aggregate_id UUID NOT NULL, aggregate_type VARCHAR(64) NOT NULL,
 event_type VARCHAR(128) NOT NULL, event_version INTEGER NOT NULL, payload JSONB NOT NULL, metadata JSONB NOT NULL,
 status VARCHAR(32) NOT NULL CHECK(status IN ('pending','processing','published','failed')), attempts INTEGER NOT NULL DEFAULT 0,
 next_attempt_at TIMESTAMPTZ, locked_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL, published_at TIMESTAMPTZ, last_error TEXT
);
CREATE INDEX outbox_pending_idx ON outbox_events(status,next_attempt_at,created_at);
CREATE TABLE processed_events (event_id UUID NOT NULL, consumer_name VARCHAR(128) NOT NULL, processed_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(event_id,consumer_name));
CREATE TABLE idempotency_keys (
 customer_id UUID NOT NULL, idempotency_key VARCHAR(255) NOT NULL, request_hash VARCHAR(128) NOT NULL, resource_type VARCHAR(64) NOT NULL,
 resource_id UUID, response_code INTEGER, response_body JSONB, status VARCHAR(32) NOT NULL CHECK(status IN ('processing','completed','failed')),
 created_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(customer_id,idempotency_key)
);
