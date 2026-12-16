# Build status

The [native chaos report](chaos-tests/REPORT.md) records the latest failure testing and the HTTP rollback failure corrected after the audit.

The [architecture audit](docs/architecture/audit.md) records the integrity defects found and corrected after the initial build. [Audit verification](docs/architecture/audit-verification.txt) records the latest test runs. The benchmark measurements below describe the initial build.

## Working and exercised

- Java 21 Spring Boot services for ingress, transaction coordination, ledger posting, fraud, audit and monitoring. Compose defines independent deployments and service-owned databases.
- PostgreSQL ledger for account opening, transfer, deposit, withdrawal and compensation. It enforces balanced immutable entries, lock-ordered atomic posting, nonnegative balances, isolated account ownership and independently reconstructed balances.
- Durable request hashing, transaction state, outbox and inbox records, Kafka redelivery handling, retry and dead-letter routing. Redis is used only for short-lived gateway throttling.
- Fraud rules with explainable scores, disposition, manual review and a labeled synthetic data generator. React explorer views for system health, transactions, audit events, journals, accounts, fraud review and reconciliation.
- OpenAPI, Compose profiles, CI definitions, event schemas, k6 generator, repeatable reconciliation and local chaos commands.

## Initial build verification

| Check | Result |
| --- | --- |
| Java 21 unit suite | 5 passed |
| Native PostgreSQL 17.7 integration suite | 7 passed, including opposite-direction locks, double-spend contention, concurrent deposit/withdrawal and reversal, randomized conservation and database immutability |
| PostgreSQL and Kafka 3.9.2 end-to-end suite | 1 passed, covering JWTs, account isolation, retry after acceptance, pending while fraud was offline, duplicate delivery, reversal, audit projection, malformed event delivery to the dead-letter topic and zero discrepancies |
| Frontend | TypeScript check and Vite production build passed. npm audit reported zero vulnerabilities |
| Browser | Chromium exercised the authenticated transaction explorer and reconciliation against live native services. README screenshots show the synthetic run |
| Compose | Both profiles render through `docker compose config`. The local host has no Docker Engine, which blocks container builds and the full Compose demonstrations |
| Redis | The end-to-end suite exercised the unavailable Redis path. A real Redis Lua concurrency test is wired into Maven/CI through Testcontainers and awaits a Docker-enabled run |

## Measured native smoke run

48 submissions, 48 HTTP 202 responses, and 48 completed transfers through one native broker, native PostgreSQL and the full processing path. The test used 12 parallel clients and eight synthetic accounts with one-cent internal transfers. There were zero reconciliation discrepancies.

| Result | Value |
| --- | ---: |
| HTTP admission phase | 0.72 s |
| Completion with drain | 3.38 s |
| Completed transfers per second including drain | 14.20 |
| Completion p50 / p95 / p99 | 2.43 / 2.63 / 2.64 s |

This is a short fixed-size integration cohort on Windows 11 with Java 21, two Kafka partitions, one consumer per role, four configured DB connections per role and Redis unavailable. The host reported an Intel Core Ultra 7 155H with 22 logical processors. It supplies a measured baseline for the test configuration. The raw measurements and reproduction command are in [benchmarks](benchmarks/README.md).

Two native k6 runs targeted 100 requests/s for five seconds each. The default run completed all 394 admitted transfers and reported 108 dropped generator iterations. The 15 ms relay trial completed all 356 admitted transfers and reported 143 dropped iterations. Both reconciled with zero discrepancies. Measured throughput including drain was 11.09 and 10.88 completed transfers/s respectively. Completion p99 was 28.84 and 26.01 seconds. The different admission counts and extra instrumentation in the second run limit causal interpretation. See the [raw results and comparison](benchmarks/README.md).

## Remaining work and known limits

- Run real Redis, Docker CI, the full chaos matrix and the offered-rate k6 sweep on a Docker host. Benchmark the 1,000 completed transfers/s goal and identify a bottleneck with aligned resource and lag traces. The current measurements establish the smoke cohort only.
- Add sustained broker and database interruption tests, packet delay/loss, precise process termination at the commit/acknowledgment boundary, and dedicated tests for concurrent service replicas. The replay test covers the accounting consequence of unacknowledged committed delivery.
- Compare optimistic and serializable concurrency experimentally. The deployed ledger uses deterministic pessimistic locking and the design records the alternatives.
- Add historical reconciliation reports, cross-service missing-record detection, full chart-of-accounts and period administration, richer fraud features and fuller benchmark controls. Current on-demand reports reconcile ledger-native balances against postings in one snapshot.
- Add first-class load and fault experiment panels to the operations console. The current controls are local CLI commands, with metrics and time series in Grafana. PostgreSQL query latency and authentication-failure fraud signals have limited coverage.
- The deployment uses one database server and one Kafka broker with demo secrets, private service ports and synthetic funds. Production identity, Kafka ACLs, TLS, managed key rotation, high availability, disaster recovery and externally immutable archives are outside the local demonstration.

See [design](docs/architecture/design.md) and [architecture decisions](docs/decisions/README.md) for the choices behind the consistency model.
