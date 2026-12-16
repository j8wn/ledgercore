# Architecture decision records

| ADR | Decision | Consequence |
| --- | --- | --- |
| 001 | Kafka is the retained transport for independently deployable workers. | Consumer groups and replay support independent recovery. Acknowledgments and replication are configured explicitly. Single-broker Compose survives process restart when its volume persists. |
| 002 | PostgreSQL is the authoritative ledger. | Multi-account validation, posting and balance updates use one ACID transaction. Journal exposures and reconciliation read that database. |
| 003 | Redis is an ephemeral rate limiter. | INCR and EXPIRE run as one Lua script per subject and minute bucket. Keys expire after 60 seconds. A Redis outage temporarily bypasses throttling, and metrics expose that condition. |
| 004 | Outbox and inbox replace cross-system atomic commit. | Kafka delivers at least once. Acknowledgment races can repeat a message. PostgreSQL constraints ensure one committed effect per identity. |
| 005 | Choose deterministic pessimistic account row locks. | Locks queue overlapping spends and unrelated account pairs can run in parallel. Optimistic version checks would require complete retries under contention. |
| 006 | Use an asynchronous saga with a synchronous posting boundary. | Intake is available while Kafka recovers. Risk outages leave pending work. Posted transfers are corrected with separate, authorized compensation. |
| 007 | Account and journal reads are ledger-consistent; audit views and telemetry are projections. | The client can see a posted balance before the durable transaction status catches up. Reconstruction loads one snapshot from the ledger's owner. |
| 008 | One artifact supplies roles with separate process and data boundaries. | Common envelope and transport code are reused. Each worker uses its own migrations and Compose database credential. Startup chooses the role. |
| 009 | Use a deterministic risk engine and fail closed on missing decisions. | Versioned reason codes and a manual queue make outcomes explainable. Redis outages cannot bypass the risk decision. |
