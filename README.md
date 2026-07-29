# FlashCart

Production-like high-concurrency e-commerce backend built with Go, PostgreSQL, Redis, Kafka and Docker. It demonstrates atomic stock reservation, overselling protection, HTTP idempotency, a transactional outbox, idempotent event processing and graceful shutdown.

## Architecture and checkout flow

`catalog-service` owns products and inventory APIs. `order-service` owns Redis carts, checkout, orders, reservations, the outbox publisher and reservation expiration. `payment-worker` consumes `OrderCreated` from the three-partition `order-events` topic and simulates a payment.

During checkout, duplicate lines are merged and sorted by product UUID. Current product snapshots and prices are loaded from PostgreSQL. One transaction conditionally decrements all inventory rows, inserts the order, item snapshots, reservations, pending payment, idempotency result and `OrderCreated`. Any failure rolls everything back. PostgreSQL constraints and conditional updates are the final overselling defense; Redis is never authoritative.

The publisher leases outbox rows with `FOR UPDATE SKIP LOCKED`, sends them with `order_id` as the Kafka key and retries with exponential backoff. The payment consumer writes `processed_events` in the same transaction as payment, order and inventory changes, so at-least-once delivery does not repeat the business effect. This does not claim end-to-end exactly-once delivery.

## Getting started

```bash
cp .env.example .env
docker compose up --build
make seed
```

Catalog is at `localhost:8081`, orders at `localhost:8080`, and Prometheus at `localhost:9090`. Use `docker compose --profile tools up --build` for Kafka UI and Redis Commander.

```bash
curl -X POST localhost:8081/api/v1/products -H "Content-Type: application/json" -d '{"sku":"PHONE-002","name":"Phone","description":"Demo","price":125000,"currency":"RUB","initial_quantity":10}'
curl localhost:8081/api/v1/products
curl -X PUT localhost:8080/api/v1/carts/CUSTOMER_UUID/items/PRODUCT_UUID -H "Content-Type: application/json" -d '{"quantity":2}'
curl localhost:8080/api/v1/carts/CUSTOMER_UUID
curl -X POST localhost:8080/api/v1/carts/CUSTOMER_UUID/checkout -H "Idempotency-Key: checkout-1"
curl -X POST localhost:8080/api/v1/orders -H "Content-Type: application/json" -H "Idempotency-Key: direct-1" -d '{"customer_id":"CUSTOMER_UUID","items":[{"product_id":"PRODUCT_UUID","quantity":1}]}'
curl localhost:8080/api/v1/orders/ORDER_UUID
curl -X POST localhost:8080/api/v1/orders/ORDER_UUID/cancel
curl localhost:8080/api/v1/orders/ORDER_UUID/payment
curl localhost:8080/health
curl localhost:8080/metrics
```

## Data, Redis and events

PostgreSQL tables are `products`, `inventory`, `orders`, `order_items`, `reservations`, `payments`, `outbox_events`, `processed_events`, and `idempotency_keys`. Product data is snapshotted into order items.

| Redis key | Purpose | TTL | Source of truth |
|---|---|---:|---|
| `cart:{customer_id}` | JSON cart | `REDIS_CART_TTL` | Redis |
| `product:{id}` | Cache-aside product | `REDIS_PRODUCT_TTL` | PostgreSQL |
| `inventory:{id}` | Inventory cache | `REDIS_INVENTORY_TTL` | PostgreSQL |
| `reservation:{order}:{product}` | Optional fast reservation view | reservation TTL | PostgreSQL |
| `lock:inventory:{id}` | Short optimization lock | lock TTL | PostgreSQL transaction |

`OrderCreated`, `OrderPaid`, `PaymentFailed`, `OrderCancelled`, and `ReservationExpired` are emitted to `order-events`; the payment worker consumes only `OrderCreated`.

## Reliability and failures

Redis product-cache failures fall back to PostgreSQL and are logged; cart operations require Redis. Kafka outages leave committed events pending in the outbox. A crashed publisher lease is recovered after `OUTBOX_PROCESSING_TIMEOUT`. A worker crash before commit has no business effect, and a crash after commit is deduplicated by `processed_events`. Expired reservations are released from PostgreSQL by a multi-instance-safe worker. Concurrent purchases can succeed only while the conditional inventory update affects a row.

## Testing

```bash
make test
make test-race
make test-integration
make test-load
make vet
make lint
```

Unit tests cover validation, normalization, stable request hashing, overflow, state transitions, payment modes and retry delay. Integration tests require Docker and are intentionally separated by the `integration` build tag.

## Configuration and limitations

All supported variables and defaults are in `.env.example`. JSON bodies are size-limited, unknown fields are rejected, SQL is parameterized, logs are structured, request IDs are propagated, and containers run as non-root.

Known limitations: no authentication, real payment provider, delivery, discounts, returns, schema registry, Kubernetes, distributed tracing or cross-service catalog API. This project targets a local production-like demonstration. Future work includes OpenTelemetry, Grafana dashboards, dead-letter topics, authentication, refunds, delivery, load shedding and distributed rate limiting.

Design details: [architecture](docs/architecture.md), [concurrency](docs/concurrency.md), and [ADRs](docs/decisions/0001-stock-reservation.md).

MIT licensed.
