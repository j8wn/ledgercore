# LedgerCore

LedgerCore is a local financial infrastructure simulator. A signed client request goes through durable admission, asynchronous fraud evaluation and an atomic double-entry posting. Operations can inspect the lifecycle, review fraud alerts, request a compensating transaction, and reconstruct every ledger balance from the journal.

All accounts and funding are synthetic. The demo uses a single PostgreSQL server and a single Kafka broker.

[Architecture audit](docs/architecture/audit.md) · [Upgrade an existing Compose volume](docs/runbooks/recovery.md#upgrade-an-existing-installation)

## Run locally

Install Docker with Compose and Python 3.10 or newer.

```sh
python scripts/local.py init
python scripts/local.py up --demo
python scripts/local.py seed --accounts 8 --transfers 12
python scripts/local.py reconcile
python scripts/local.py token operator ADMIN
```

The operations console is at [localhost:4173](http://localhost:4173), the gateway at [localhost:8080](http://localhost:8080), and Grafana at [localhost:3000](http://localhost:3000). Paste the generated administrator token into the console. Grafana's local administrator password is generated in `.env`. The smaller profile is `python scripts/local.py up`. Flyway applies migrations on each worker boot. Use `python scripts/local.py infra` for only PostgreSQL, Kafka and Redis.

## Architecture

```mermaid
flowchart LR
  Client --> Gateway
  Gateway --> Redis[(Redis rate limits)]
  Gateway --> Transactions
  Gateway --> Ledger
  Gateway --> Fraud
  Gateway --> Audit
  Gateway --> Monitoring
  Transactions <--> Kafka
  Fraud <--> Kafka
  Ledger <--> Kafka
  Kafka --> Audit
  Kafka --> Monitoring
  Transactions --> T[(Transaction database)]
  Fraud --> F[(Fraud database)]
  Ledger --> L[(Ledger database)]
  Audit --> A[(Audit database)]
  Audit --> Ledger
  Prometheus --> Grafana
  Prometheus -. metrics .-> Gateway & Transactions & Ledger & Fraud & Audit & Monitoring
```

Deployments share a Java 21 artifact with role-specific controllers, listeners, schemas and credentials. The data stores are separately owned PostgreSQL databases on one local server. The gateway forwards the caller's signed JWT to the service responsible for each route. Kafka carries versioned envelopes, Redis provides short-lived gateway limits, and the React/TypeScript console queries protected operations endpoints. Spring Boot integrates Spring Security, JDBC, Flyway, Micrometer and OpenTelemetry. Testcontainers supplies infrastructure in CI. [Dependency compatibility](docs/architecture/dependencies.md)

```mermaid
flowchart LR
  RECEIVED --> VALIDATED --> RISK_PENDING
  RISK_PENDING --> RISK_APPROVED
  RISK_PENDING --> REVIEW_REQUIRED
  RISK_PENDING --> REJECTED
  REVIEW_REQUIRED --> RISK_APPROVED
  REVIEW_REQUIRED --> REJECTED
  RISK_APPROVED --> PROCESSING --> POSTED --> COMPLETED
  PROCESSING --> FAILED
  COMPLETED --> REVERSAL_PENDING --> REVERSED
  REVERSAL_PENDING -->|Compensation declined| COMPLETED
```

## API example

Generate a customer token with `python scripts/local.py token synthetic CUSTOMER`. Use two account IDs printed by `seed` with the default subject. These commands use a POSIX shell.

```sh
TOKEN=$(python scripts/local.py token synthetic CUSTOMER)
curl -X POST http://localhost:8080/api/v1/transactions \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: example-transfer-001" \
  -d '{"from":"REPLACE_WITH_SOURCE_UUID","to":"REPLACE_WITH_TARGET_UUID","amountMinor":25000,"currency":"USD","kind":"TRANSFER","location":"US"}'
```

A successful admission returns HTTP `202`, a `Location` header and a `transactionId`. GET that location with the same bearer token to see the authoritative workflow state. Retry an ambiguous submission with the same key and body. A different canonical body for an existing key returns `409`. The [OpenAPI definition](docs/api/openapi.json) describes the endpoints and [API examples](docs/api/examples.md) cover reconciliation, reversals and manual review.

## Financial consistency

- Every committed posting has one debit and one equal credit, in USD minor units. A customer's deposit balance is a liability from the bank's perspective. A transfer debits the sender's liability and credits the receiver's.
- PostgreSQL locks both accounts in UUID order, checks ownership and funds, writes two immutable entries and updates both materialized balances in one transaction. A deferred database trigger rejects incomplete or unbalanced journals.
- The transaction, fraud and ledger workers authenticate workflow messages and persist inbox claims with their effects and resulting outbox envelopes. Kafka delivery is at least once. Persistent request keys, event IDs, immutable posting outcomes and reversal uniqueness enforce effectively-once financial effects.
- A fraud outage leaves admitted transactions pending. Broker availability is decoupled from admission by the outbox. Transient storage failures retain the Kafka offset for retry. Invalid messages go to a dead-letter topic for review and replay. A reversal books a separate journal, and insufficient funds can decline that individual attempt.
- Reconciliation independently aggregates immutable journal entries by normal account side. It also reports aggregate customer liabilities and synthetic cash. The command exits unsuccessfully on a discrepancy.

## Verify and measure

```sh
mvn -B -ntp verify
cd frontend && npm ci && npm run build
```

Run the Maven command with Java 21 and a running Docker engine. Native PostgreSQL/Kafka can be selected for the applicable suites with `LC_TEST_JDBC` and `LC_TEST_KAFKA`.

- [Build and verification status](BUILD_STATUS.md)
- [Benchmark procedure and workload modes](benchmarks/README.md)
- [Measured benchmark charts](benchmarks/charts.html)
- [Local fault injection](chaos-tests/README.md)
- [Technical design and ownership boundaries](docs/architecture/design.md)
- [Architecture decisions](docs/decisions/README.md)
- [Operations runbook](docs/runbooks/recovery.md)

## Operations console

These captures show the console connected to the native PostgreSQL and Kafka demonstration with synthetic funds.

![Transaction explorer](docs/screenshots/transactions.png)

![Ledger reconciliation](docs/screenshots/reconciliation.png)
