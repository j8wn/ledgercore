# LedgerCore technical design

## Durable boundaries

| Component | Owned data | Consistency |
| --- | --- | --- |
| Gateway | Redis fixed-window rate counters | Ephemeral and atomic within an individual Redis script |
| Transaction | `transfers`, `reversal_requests`, inbox and outbox | Atomic state transition, idempotency claim and emission; saga status lags the ledger |
| Fraud | `assessments`, `reviews`, inbox and outbox | Atomic decision and emission; pending until evaluation |
| Ledger | `accounts`, `account_requests`, `periods`, `journals`, `entries`, `posting_receipts`, inbox and outbox | Atomic account opening and posting, row-locked spends, stable outcomes, snapshot read for reconciliation |
| Audit | `lifecycle` and inbox | Ordered projection per transaction and eventually consistent |
| Monitoring | In-memory sampled broker offsets | Eventually consistent; unavailable measurements are marked unknown |

The audit endpoint delegates reconstruction to the owner of the entries and balances, using the caller's scoped token. Thus both sides of the comparison come from one SQL snapshot. Reports are generated on demand. Historical stability comes from preserving entries; storing scheduled report history is a separate capability.

## Financial model and isolation

The bank's balance sheet includes a synthetic cash asset and customer deposit liabilities. A deposit debits cash and credits the customer's liability. A withdrawal debits a customer's liability and credits cash. Internal transfers move liability from sender to receiver. The sum of customer liabilities equals synthetic cash after any supported operation. All posting types use exactly two positive-magnitude lines with an explicit side. Materialized balances are denominated in integer cents. The posting function checks intermediate sums as exact decimal integers before updating signed 64-bit balances.

A posting takes sorted advisory locks on the posting identity and, for reversals, the original identity. It obtains both account row locks in database UUID order and validates the exact tuples returned by that locking statement. READ COMMITTED is explicit in the data source. This prevents competing spends from validating against the same committed funds and prevents accounts absent from the lock snapshot from entering the posting. Period row locks serialize posting versus changes to period closure status. The period seed is one open development window. There is no period-close UI.

A deferred constraint checks exactly two equal opposite lines on commit. FKs tie currencies to both sides and the journal. Database triggers block updates, deletes, truncation and appending lines in a later transaction. The ledger runtime uses scoped posting and opening functions. Only the migration owner maintains tables and privileges. Reconciliation checks the materialized balances, journal shape and aggregate cash and liabilities in one statement.

A versioned optimistic implementation would use guarded updates on both account versions and restart the entire transaction on a stale version. It avoids waiting before validation, at the cost of discarded work and retry amplification on hot accounts. Serializable isolation would add conflict detection and possible serialization failures and still requires complete transaction retries. LedgerCore uses ordered row locks and bounded delivery retries. A native optimistic/serializable throughput comparison has not been performed.

## Message processing

Topic keys are transaction UUIDs. Each topic preserves append order for a single transaction key. Different topics have no common order. The commands and results of the saga are causally gated by a committed producer state. A reconstructed outbox publish retains the original event ID and Kafka key. Instances select one eligible event per transaction at a time and use `FOR UPDATE SKIP LOCKED` to share independent batches. Producer acknowledgment precedes the update of `published_at`. A crash between those steps produces a safe duplicate. Polling the database recovers unpublished work on restart.

The record listener commits its PostgreSQL transaction before returning and Kafka commits offsets after return. A crash after DB commit can cause redelivery; the unique inbox ID means the second delivery makes no financial change. Journal identity and unique compensation link add business-level barriers. Fraud manual decisions and automated decisions use the same topic and transaction key. Per-service group offsets and outbox rows are persistent checkpoints. Replay should preserve the original ID. Version 1 accepts precisely the supported type and schema version. Introduce an incompatible version on new topics with a deliberate migration. [Event envelope](../../shared/event-schemas/v1.json)

Authenticated envelopes are checked against the receiving role and transaction replies must match an issued command. The inbox detects changed content under the same event ID. Recognized infrastructure failures, including lock timeouts, retain the financial message for retry. Invalid messages use bounded retry and dead-letter publication. For a parked workflow, resolve the root cause and redrive the saved outbox record. Business denials such as insufficient funds are immutable ledger receipts. An ambiguous HTTP outcome is safely retryable.

## Authorizations and failure boundaries

JWTs require a signed local issuer, audience, subject and expiration. Gateway routing has a fixed service map. Each service validates the token and enforces role and ownership independently. The ledger rechecks the source owner during posting. Synthetic deposits, positive opening balances and openings for another subject require operations privileges. Redis bypasses limits when connectivity is lost and the gateway increments a degradation counter. PostgreSQL, Kafka and worker endpoints are private to the Compose network. Worker signatures use a separate shared secret. Production would require independently authenticated worker identities, Kafka ACLs, encrypted transport, separate migration execution, operational segregation and immutable external archival.

## Scaling and observability

Increase independent transaction/ledger replicas and Kafka partitions while retaining stable keys. Monitor pool utilization and lag before raising Kafka consumer concurrency. The synthetic cash account intentionally concentrates cash movements. The outbox sorts per transaction and limits each batch to 64, making it a plausible independent throughput limit that requires measurement. Other plausible limits include per-owner fraud serialization and database write throughput. Resource limits and infrastructure topology belong in benchmark evidence.

Micrometer records HTTP distributions, admitted and completed counters, end-to-end and fraud timers, posting outcomes, duplicate deliveries, outbox retries, JVM and pool metrics. Broker offsets provide lag and retained dead letters. The outbox preserves a trace parent across asynchronous relay and starts a downstream span. The trace exporter ships OTLP over HTTP to a development collector. Log export provides a demonstration path; a durable trace storage backend is outside this setup.
