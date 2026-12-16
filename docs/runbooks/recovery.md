# Local recovery runbook

## Broker or outbox backlog

1. Check `docker compose ps`, Kafka availability in the operations view and the Grafana lag and outbox retry panels.
2. Restore the broker and its existing volume. Check producer send timeouts and recent worker logs. Inspect unpublished counts in the affected worker database with `SELECT count(*) FROM outbox WHERE published_at IS NULL`.
3. Confirm backlog decreases and pending transactions reach a terminal state or the review queue. Reconcile with `python scripts/local.py reconcile`.

## Poison events and redrive

1. Inspect the local `lc.dead.v1` topic with the Kafka console consumer. Record the original topic, partition and offset from headers. Use only synthetic payloads.
2. Fix the affected worker, schema compatibility or service availability. Look up the original envelope in the producing outbox.
3. Run `python scripts/local.py replay EVENT_UUID`. This preserves its original Kafka key, topic and event ID. Unknown malformed events require investigation. They have no supported replay record.
4. Poll status and reconcile. Keep the dead-letter record as evidence. A repaired valid event that was absent from the outbox must be reconstructed from durable domain evidence by an operator before replay.

The replay command attaches a workflow signature to the original topic, key and body. A recognized storage interruption keeps retrying the original offset. Examine `ledgercore_event_infrastructure_retry_total` and consumer lag before redriving. Retry of a declined posting ID returns the original denial. A new reversal intent requires a new HTTP idempotency key.

## Storage or risk outage

Preserve volumes and restart the affected local service. Inspect readiness and retry counts. Clients retry ambiguity with the same request key. Transactions that require fraud evaluation remain pending until the fraud consumer returns. If a posting has committed, recover its status via Kafka or outbox replay. Changing a status row manually could conceal an existing journal.

## Funds or reconciliation incident

Record the report, affected account IDs and related transaction and journal IDs. Stop affected traffic before investigating. Compare the materialized balance with the independently reconstructed figure and audit causal timeline. Use an authorized compensating entry when an existing posting was validly booked and needs undoing. If the discrepancy is a balance projection defect, repair that projection from the verified journal under a reviewed maintenance procedure. Preserve all original records.

## Recovery scope

Compose experiments recover single processes or local services using their current volumes. Full disaster recovery requires tested PostgreSQL backups and point-in-time recovery, coordinated Kafka/outbox restoration, replica or quorum design, and defined recovery objectives.

## Upgrade an existing installation

1. Pause admission, drain outstanding workflow records and reconcile the ledger. Resolve ambiguous outcomes before the change. Preserve database and Kafka volumes.
2. Run `python scripts/local.py init` to add the event signing secret and runtime database password to the existing environment file. Preserve the existing keys.
3. On an existing PostgreSQL volume, provision the new login once using a privileged local psql session. Create `ledger_runtime` with `CREATE ROLE ledger_runtime LOGIN;`, set its password interactively with `\password ledger_runtime` using `DB_LEDGER_RUNTIME_PASSWORD`, then run `GRANT CONNECT ON DATABASE ledger TO ledger_runtime;`. Fresh volumes do this during initialization.
4. Rebuild and restart the workers together. Flyway preserves the original migration checksums. If ledger migration reports contradictory historical outcomes, investigate the journal and outbox evidence before resuming.
5. Verify migration, read-only ledger access and normal posting, then restore admission. If an old unsigned record was parked at cutover, use the replay command on the canonical producer outbox event. Keep the retained outboxes until all legacy commands and replies are reconciled.
