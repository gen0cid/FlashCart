# Redis cart storage
## Context
Carts are ephemeral and need atomic replacement plus TTL.
## Decision
Store a compact JSON document and replace it with one Redis `SET`.
## Consequences
Operations are simple and atomic per cart; large carts rewrite the value.
## Alternatives Considered
Hashes complicate metadata and expiry handling without benefit at the configured cart limit.
