# Transactional outbox
## Context
Database state and Kafka cannot share a transaction.
## Decision
Persist stable events beside business changes, then publish with leased batches.
## Consequences
Delivery is at least once and consumers must deduplicate.
## Alternatives Considered
Direct handler publication leaves a dual-write failure window.
