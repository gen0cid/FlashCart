# Concurrency

Overselling is prevented by `UPDATE inventory ... WHERE available_quantity >= quantity`. Zero affected rows means insufficient stock. All lines are updated inside one PostgreSQL transaction, so one failure rolls back every reservation, order row and outbox row.

Duplicate product lines are merged and product UUIDs are sorted before updates. This stable lock acquisition order reduces deadlocks. Version columns implement optimistic locking for product edits, while inventory uses conditional atomic updates. Redis locks are only an optional contention optimization and never the correctness boundary.

HTTP idempotency inserts `(customer_id, idempotency_key)` before doing work. The normalized request hash detects key reuse with different content; the completed resource is replayed. Kafka processing uses `(event_id, consumer_name)` in the same transaction as its business effect.
