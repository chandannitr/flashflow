# Architecture Decision Records (ADRs)

FlashFlow uses ADRs to document significant architectural decisions. Each ADR follows the format: **Context → Decision → Consequences → Implementation**.

| ADR | Title | Summary |
|-----|-------|---------|
| [ADR-001](ADR-001-token-bucket-vs-sliding-window.md) | Token Bucket vs Sliding Window | 5 algorithms for different accuracy/burst trade-offs |
| [ADR-002](ADR-002-redis-distributed-limits.md) | Redis Distributed Rate Limiting | Atomic Lua script, hierarchical policies, fail-closed |
| [ADR-003](ADR-003-postgresql-authoritative-inventory.md) | PostgreSQL Authoritative Inventory | Conditional UPDATE + CHECK constraints = zero overselling |
| [ADR-004](ADR-004-orchestrated-saga.md) | Orchestrated Saga | Order service drives, explicit compensation, state machine |
| [ADR-005](ADR-005-transactional-outbox.md) | Transactional Outbox | Same-DB-transaction event store + relay + consumer dedup |
| [ADR-006](ADR-006-mvc-services-reactive-gateway.md) | MVC Services, Reactive Gateway | Blocking services + virtual threads, non-blocking edge |
| [ADR-007](ADR-007-fifo-admission-token-redemption.md) | FIFO Admission | Redis sorted set queue + single-use token redemption |
| [ADR-008](ADR-008-adaptive-rate-controller.md) | Adaptive Rate Controller | AIMD in Lua, reacts to latency + errors, auto-recovers |

## Reading Order

For interview prep, read in this order:
1. **ADR-001** — Algorithm foundations
2. **ADR-002** — Distributed limits
3. **ADR-003** — Why PostgreSQL for inventory
4. **ADR-004** — Saga orchestration
5. **ADR-005** — Exactly-once via outbox
6. **ADR-006** — Thread model rationale
7. **ADR-007** — Admission fairness
8. **ADR-008** — Adaptive protection

See also: [INTERVIEW_PREP.md](../INTERVIEW_PREP.md) for detailed talking points.