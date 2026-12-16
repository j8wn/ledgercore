# LedgerCore chaos engineering report

Three corrected trials completed **3,600 of 3,600 planned movements** with one debit account per 1,200-transfer cohort. PostgreSQL and Kafka were real native processes. Each trial verified the exact journal and posting receipt census, each participating account's expected balance, and system reconciliation. The gateway availability experiment used a loopback Redis-protocol fixture.

## Measurements

| Corrected trial | Planned and completed | Peak durably pending | HTTP attempts before retry | Terminal client failures | Restore to verified drain | Extra journals | Reconciliation discrepancies |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| Consumer kill, signed duplicates and transaction restart | 1,200 | 1,200 | 1,200 × 202 | 0 | 36.312 s | 0 | 0 |
| PostgreSQL disconnect, Kafka delay and Kafka disconnect | 1,200 | 1,200 | 1,200 × 202, 107 × 503, 5 × 500 | 0 | 31.529 s | 0 | 0 |
| Redis-protocol fixture stop and restart | 1,200 | 1,200 | 1,200 × 202 | 0 | 32.052 s | 0 | 0 |

“HTTP attempts” includes retried submissions. The gateway returned an HTTP error for 112 network-trial attempts. All their logical request keys ultimately completed. “Peak durably pending” is a sampled transaction database count for the cohort. “Restore to verified drain” starts when the final fault step and its immediate accounting check end, and includes client completion, drainage and final verification. It measures this finite burst. Fault duration and total cohort duration are available in the JSON.

| Fault step | Durably pending when injected | Observed mechanism | Accounting after fault restored |
| --- | ---: | --- | --- |
| Kill ledger JVM and restart | 48 | 35.160 s from kill to readiness | 0 mismatches and 0 negative balances |
| Duplicate approval envelope | 1,200 | All 30 additional signed copies observed by ledger deduplication metric | 0 mismatches and 0 negative balances |
| Kill transaction JVM and restart | 1,200 | 14.960 s from kill to readiness | 0 mismatches and 0 negative balances |
| Interrupt worker PostgreSQL sockets | 69 | 6.523 s gate closure and 40 refused proxy connections | 0 mismatches and 0 negative balances |
| Add Kafka network delay | 73 | 180 ms one-way TCP forwarding delay lasting 4.504 s, 111 delayed chunks | 0 mismatches and 0 negative balances |
| Interrupt Kafka client sockets | 136 | 7.044 s gate closure and 100 refused proxy connections | 0 mismatches and 0 negative balances |
| Stop and restart rate-limit fixture | 69 | 10.225 s to fixture restart and PING, 714 gateway requests observed in the degraded-rate-limit counter | 0 mismatches and 0 negative balances |

Post-fault snapshots also checked that aggregate customer liabilities still equaled both the baseline cohort total and the synthetic cash asset. Once each cohort drained, the harness checked two journal lines of the correct amount and direction for every completed ID, one POSTED receipt per ID and no extra journal after accounting for fixture openings. The final participating balances matched all planned transfers.

## Defect discovered and fixed

The initial network experiment returned **six HTTP 403 responses during the PostgreSQL outage**, alongside 108 HTTP 503 responses. Application logs recorded JDBC rollback failure at the time. The rollback failure was wrapped in a Spring `TransactionSystemException` that the HTTP advice did not handle. The default error dispatch surfaced as a denial. The client stopped retrying those six keys. The 1,194 admitted transactions completed with zero accounting discrepancies, while the planned-balance oracle detected the six absent intents.

`ApiErrors.transactionOutcome` now handles ambiguous commit and rollback failures explicitly. It returns structured 503 for recognized transient storage errors and a structured unknown-outcome 500 for other transaction-system errors. It shares the classifier in `StorageFailures` with the Kafka error handler. The client continues using the original idempotency key. `RulesTest.brokenJdbcConnectionDuringRollbackProducesRetryableServiceUnavailable` distinguishes a closed connection from a constraint error. The repeat trial had no HTTP 403s, reconciled all 1,200 intents and required no manual replay. The five observed 500 responses were retried successfully.

## Reproduce

Follow the [native lab setup](README.md#native-chaos-lab). Each run starts disposable PostgreSQL and Kafka state and authenticates event copies from the originating outbox with HMAC-SHA256. The Node runner creates and controls only its own child processes and binds the lab to loopback. The faults break the workers' PostgreSQL and Kafka client paths while administration continues on local test sockets. The generator uses 36 request loops and the same key for every retry. It generates small USD transfers from one funded source to seven recipients in rotation. The broker has six partitions with two consumers per role, worker pools have six connections and relay delay is 10 ms.

The recorded host was Windows with an Intel Core Ultra 7 155H. Java was 21, PostgreSQL was 17.7 and Kafka was 3.9.2. Read the signed-off cohort and time series in [corrected process and network data](evidence/native-process-network.json), [fixture outage data](evidence/native-redis-fixture.json) and [initial failure data](evidence/native-before-fix.json). The benchmark reports under `benchmarks/` describe different, earlier k6 runs.

## Limits

The experiment interrupted process and client connectivity on one host. Quorum failover, node-loss durability, a precisely timed post-commit/pre-ack process termination and sustained throughput guarantees remain unverified. Generator overhead, the one-debit-account workload and short fixed cohorts constrain comparisons. Native Redis could not run in this sandbox. The fixture measures Lettuce connectivity and gateway fallback, and the lab supports repeating the trial with a real `redis-server`.
