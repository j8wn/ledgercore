# Local API examples

All times are UTC. Request a JWT using `python scripts/local.py token SUBJECT ROLE`. Send it as `Authorization: Bearer TOKEN`. Use a different `Idempotency-Key` for each intended mutation. Keys are scoped by caller and endpoint operation namespace. Transfer, deposit and withdrawal share the movement submission namespace. Reusing a movement key with a different kind conflicts. An empty reversal body is accepted. Use the `Location` from a `202` to poll.

| Role | Access |
| --- | --- |
| CUSTOMER | Open zero-balance synthetic accounts for self, view own accounts and submitted movements, transfer and withdraw from owned accounts |
| OPS | Open funded synthetic accounts for a named subject, inspect all accounts and transactions, submit synthetic deposits, request reversals, inspect journals, health and reconciliation |
| FRAUD | Inspect the flag queue and approve or reject pending reviews, with ordinary self-scoped customer routes |
| ADMIN | Operations and fraud permissions |
| METRICS | Actuator scrape and detailed health |

## Open a synthetic account

```http
POST /api/v1/accounts
Authorization: Bearer OPS_TOKEN
Idempotency-Key: open-001
Content-Type: application/json

{"openingMinor":50000,"currency":"USD","owner":"synthetic"}
```

A customer can open a self-owned account by sending `{"openingMinor":0,"currency":"USD"}`. A `201` response contains `accountId` and `synthetic`. `GET /api/v1/accounts/{id}/balance` returns `balanceMinor` as a decimal string to preserve all integer digits in JavaScript.

## Read status and resolve review

`GET /api/v1/transactions/{id}` returns fields including `state`, `last_outcome`, `correlation_id`, and `request_body` (the stored canonical JSON string). `GET /api/v1/audit/transactions/{id}` returns an eventually consistent event timeline. An analyst can submit a decision with:

```http
POST /api/v1/fraud/reviews/TRANSACTION_UUID/decision
Authorization: Bearer FRAUD_TOKEN
Idempotency-Key: review-001
Content-Type: application/json

{"decision":"APPROVE"}
```

Response `204` indicates durable review admission. The decision reaches the transaction via Kafka.

## Reverse and reconcile

```http
POST /api/v1/transactions/TRANSACTION_UUID/reverse
Authorization: Bearer OPS_TOKEN
Idempotency-Key: reverse-001
```

This returns `202` and a unique `reversalId`. Poll the `Location` at `/api/v1/transactions/{id}/reversals/{posting}` for that attempt. Retrying with the same key returns the same location and preserves any original decline. If an operator intends another reversal after funds become available, submit a new key. Inspect `GET /api/v1/ledger/journals` for its compensation and `GET /api/v1/reconciliation/reports` for a consistent balance reconstruction. Lists accept `limit` and `offset`. Transaction listing accepts `state` as well. Example error:

```json
{"code":"IDEMPOTENCY_CONFLICT","correlationId":"fb13fd05-f312-4cef-b25e-1656094aa368"}
```
