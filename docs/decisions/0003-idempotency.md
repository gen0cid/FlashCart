# Idempotency
## Context
Clients retry checkout and concurrent duplicates are possible.
## Decision
Persist a normalized request hash and completed resource under a PostgreSQL unique key.
## Consequences
Identical retries replay; different bodies conflict.
## Alternatives Considered
Redis-only keys do not survive eviction or outage.
