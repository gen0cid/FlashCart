# Architecture

PostgreSQL is the source of truth for products, inventory, orders, payments, reservations, idempotency and events. Redis owns expiring carts and provides rebuildable caches. Kafka provides at-least-once event delivery.

The catalog boundary handles product and inventory administration. The order boundary handles checkout and lifecycle changes. Payment processing is asynchronous. Transactional outbox bridges PostgreSQL and Kafka without a dual-write window. Horizontal publisher and expiration instances coordinate with `FOR UPDATE SKIP LOCKED`; Kafka partitions preserve per-order ordering.

Degraded Redis cache operations fall back to PostgreSQL. Kafka downtime accumulates pending outbox rows. PostgreSQL downtime makes readiness fail and write operations unavailable. Recovery requires no manual reconciliation for committed orders.
