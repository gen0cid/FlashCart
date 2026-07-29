# Stock reservation
## Context
Concurrent checkout must never create negative inventory.
## Decision
Use sorted conditional PostgreSQL updates in one transaction.
## Consequences
Correctness survives Redis failure; hot rows may contend.
## Alternatives Considered
Redis-only counters and unsorted `SELECT FOR UPDATE` were rejected.
