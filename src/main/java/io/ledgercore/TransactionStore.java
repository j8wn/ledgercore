package io.ledgercore;

import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@ConditionalOnProperty(name = "lc.role", havingValue = "transaction")
class TransactionStore implements EventHandler {
    private final JdbcClient sql;
    private final Messaging bus;
    private final com.fasterxml.jackson.databind.ObjectMapper json;
    private final MeterRegistry metrics;
    private final java.util.concurrent.atomic.AtomicLong pending = new java.util.concurrent.atomic.AtomicLong(-1L);

    TransactionStore(JdbcClient sql, Messaging bus, com.fasterxml.jackson.databind.ObjectMapper json,
                     MeterRegistry metrics) {
        this.sql = sql;
        this.bus = bus;
        this.json = json;
        this.metrics = metrics;
        metrics.gauge("ledgercore.transaction.pending", pending);
    }

    @Transactional
    public UUID submit(String owner, String key, UUID correlation, Events.Transfer request) {
        request.validate();
        String body = bus.encode(request);
        String hash = hash(body);
        UUID id = UUID.randomUUID();
        int inserted = sql.sql("""
            INSERT INTO transfers(id,owner_id,request_key,request_hash,request_body,state,correlation_id)
            VALUES (?,?,?,?,?,'RECEIVED',?) ON CONFLICT(owner_id,request_key) DO NOTHING
            """).params(id, owner, key, hash, body, correlation).update();
        if (inserted == 0) {
            var prior = sql.sql("SELECT id,request_hash FROM transfers WHERE owner_id=? AND request_key=?")
                .params(owner, key).query().singleRow();
            if (!hash.equals(prior.get("request_hash"))) throw ApiError.conflict("IDEMPOTENCY_CONFLICT");
            return (UUID) prior.get("id");
        }
        Row row = new Row(id, owner, request, State.RECEIVED, correlation, null, Instant.now());
        lifecycle(row, null, null);
        row = move(row, State.VALIDATED, null, null);
        row = move(row, State.RISK_PENDING, null, null);
        send(row, Events.Type.CREATED, null, null, null);
        org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
            new org.springframework.transaction.support.TransactionSynchronization() {
                @Override public void afterCommit() { metrics.counter("ledgercore.transaction.accepted").increment(); }
            });
        return id;
    }

    @Transactional
    public UUID reverse(UUID id, String operator, String key, UUID correlation) {
        UUID posting = UUID.randomUUID();
        Row row = lock(id);
        int inserted = sql.sql("""
            INSERT INTO reversal_requests(owner_id,request_key,transaction_id,posting_id) VALUES (?,?,?,?)
            ON CONFLICT DO NOTHING
            """).params(operator, key, id, posting).update();
        if (inserted == 0) {
            var existing = sql.sql("""
                SELECT transaction_id,posting_id FROM reversal_requests WHERE owner_id=? AND request_key=?
                """).params(operator, key).query().singleRow();
            if (!id.equals(existing.get("transaction_id"))) throw ApiError.conflict("IDEMPOTENCY_CONFLICT");
            return (UUID) existing.get("posting_id");
        }
        if (row.state != State.COMPLETED) throw ApiError.conflict("TRANSACTION_NOT_REVERSIBLE");
        sql.sql("UPDATE transfers SET reversal_id=?,correlation_id=? WHERE id=?").params(posting, correlation, id).update();
        row = new Row(id, row.owner, row.transfer, row.state, correlation, posting, row.created);
        row = move(row, State.REVERSAL_PENDING, null, null);
        send(row, Events.Type.REVERSE, null, null, posting);
        return posting;
    }

    @Override
    public void handle(Events.Event e) {
        Row row = lock(e.transactionId());
        if (!row.owner.equals(e.payload().owner())) {
            throw invalidReply("Workflow owner does not match the admitted transaction");
        }
        switch (e.type()) {
            case CREATED -> {
                requireIssued(row.id, e.eventId(), e.correlationId(), Events.CREATED, null);
                if (row.state == State.RISK_PENDING) send(row, Events.Type.EVALUATE, e.eventId(), null, null);
            }
            case DECISION -> {
                requireIssued(row.id,e.causationId(),e.correlationId(),Events.EVALUATE,null);
                String outcome = e.payload().outcome();
                if (row.state == State.RISK_PENDING || row.state == State.REVIEW_REQUIRED) {
                    State next = switch (outcome) {
                        case "APPROVE" -> State.RISK_APPROVED;
                        case "REVIEW" -> State.REVIEW_REQUIRED;
                        default -> State.REJECTED;
                    };
                    if (next != row.state) row = move(row, next, e.eventId(), outcome);
                    if (next == State.RISK_APPROVED) {
                        row = move(row, State.PROCESSING, e.eventId(), null);
                        send(row, Events.Type.APPROVED, e.eventId(), null, row.id);
                    }
                }
            }
            case RESULT -> applyResult(row, e);
            default -> throw new IllegalArgumentException("Unexpected transaction input");
        }
    }

    private void applyResult(Row row, Events.Event event) {
        UUID posting = event.payload().postingId();
        String outcome = event.payload().outcome();
        requireIssued(row.id,event.causationId(),event.correlationId(),
            row.id.equals(posting) ? Events.APPROVED : Events.REVERSE,posting);
        if ("POSTING_ID_CONFLICT".equals(outcome)) {
            throw invalidReply("Ledger reported a conflicting posting identity");
        }
        boolean posted = "POSTED".equals(outcome);
        if (row.state == State.PROCESSING && row.id.equals(posting)) {
            if (!posted) {
                move(row, State.FAILED, event.eventId(), outcome);
                return;
            }
            row = move(row, State.POSTED, event.eventId(), outcome);
            move(row, State.COMPLETED, event.eventId(), outcome);
            Instant created = row.created;
            org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                new org.springframework.transaction.support.TransactionSynchronization() {
                    @Override public void afterCommit() {
                        metrics.timer("ledgercore.completion").record(Duration.between(created, Instant.now()));
                    }
                });
        } else if (row.state == State.REVERSAL_PENDING && posting.equals(row.reversal)) {
            int recorded = sql.sql("""
                UPDATE reversal_requests SET outcome=? WHERE transaction_id=? AND posting_id=? AND outcome IS NULL
                """).params(outcome,row.id,posting).update();
            if (recorded != 1) throw new IllegalStateException("Missing pending reversal request");
            move(row, posted ? State.REVERSED : State.COMPLETED, event.eventId(), outcome);
        }
    }

    private void requireIssued(UUID transaction, UUID cause, UUID correlation, String topic, UUID posting) {
        if (cause == null || !sql.sql("""
            SELECT EXISTS (SELECT 1 FROM outbox WHERE transaction_id=:transaction AND event_id=:cause AND topic=:topic
                AND body::jsonb->>'correlationId'=:correlation
                AND body::jsonb #>> '{payload,postingId}' IS NOT DISTINCT FROM :posting)
            """).param("transaction",transaction).param("cause",cause).param("topic",topic)
            .param("correlation",correlation.toString()).param("posting",posting == null ? null : posting.toString())
            .query(Boolean.class).single()) {
            throw invalidReply("No matching issued workflow command");
        }
    }

    private Messaging.MalformedEvent invalidReply(String message) {
        return new Messaging.MalformedEvent(new IllegalArgumentException(message));
    }

    private Row move(Row row, State next, UUID cause, String outcome) {
        if (!row.state.allows(next)) throw new IllegalStateException("Invalid transition");
        sql.sql("UPDATE transfers SET state=?,modified_at=now(),last_outcome=? WHERE id=?")
            .param(1, next.name()).param(2, outcome).param(3, row.id).update();
        var updated = new Row(row.id, row.owner, row.transfer, next, row.correlation, row.reversal, row.created);
        lifecycle(updated, cause, outcome);
        return updated;
    }

    private void lifecycle(Row row, UUID cause, String outcome) {
        send(row, Events.Type.LIFECYCLE, cause, outcome, row.reversal);
    }

    private void send(Row row, Events.Type type, UUID cause, String outcome, UUID posting) {
        bus.emit(type, row.id, row.correlation, cause,
            new Events.Payload(row.owner, row.transfer, row.state.name(), outcome, posting));
    }

    Map<String, Object> get(UUID id, String owner, boolean staff) {
        return sql.sql("""
            SELECT id,owner_id,state,last_outcome,reversal_id,correlation_id,created_at,modified_at,
                request_body FROM transfers WHERE id=? AND (owner_id=? OR ?)
            """).params(id, owner, staff).query().listOfRows().stream().findFirst().orElseThrow(() -> ApiError.notFound("TRANSACTION_UNAVAILABLE"));
    }

    Map<String,Object> reversal(UUID id, UUID posting, String owner, boolean staff) {
        return sql.sql("""
            SELECT r.transaction_id,r.posting_id,r.outcome,
                CASE WHEN r.outcome IS NULL THEN 'PENDING' WHEN r.outcome='POSTED' THEN 'REVERSED'
                     WHEN r.outcome='LEGACY_UNKNOWN' THEN 'UNKNOWN' ELSE 'DECLINED' END AS state
            FROM reversal_requests r JOIN transfers t ON t.id=r.transaction_id
            WHERE r.transaction_id=? AND r.posting_id=? AND (t.owner_id=? OR ?)
            """).params(id,posting,owner,staff).query().listOfRows().stream().findFirst()
            .orElseThrow(() -> ApiError.notFound("REVERSAL_UNAVAILABLE"));
    }

    List<Map<String, Object>> recent(String owner, boolean staff, String state, int limit, int offset) {
        return sql.sql("""
            SELECT id,owner_id,state,last_outcome,created_at,modified_at,request_body FROM transfers
            WHERE (owner_id=? OR ?) AND (CAST(? AS text) IS NULL OR state=?)
            ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?
            """).param(1,owner).param(2,staff).param(3,state).param(4,state).param(5,limit).param(6,offset)
            .query().listOfRows();
    }

    long pendingCount() {
        return sql.sql("SELECT count(*) FROM transfers WHERE state IN ('RISK_PENDING','REVIEW_REQUIRED','PROCESSING','REVERSAL_PENDING')")
            .query(Long.class).single();
    }

    @org.springframework.scheduling.annotation.Scheduled(fixedDelay = 10000)
    void sampleBacklog() {
        try {
            pending.set(pendingCount());
        } catch (org.springframework.dao.DataAccessException unavailable) {
            pending.set(-1L);
        }
    }

    private Row lock(UUID id) {
        return sql.sql("SELECT * FROM transfers WHERE id=? FOR UPDATE").param(id).query((rs, index) -> {
            try {
                return new Row(id, rs.getString("owner_id"), json.readValue(rs.getString("request_body"), Events.Transfer.class),
                    State.valueOf(rs.getString("state")), rs.getObject("correlation_id", UUID.class),
                    rs.getObject("reversal_id", UUID.class), rs.getTimestamp("created_at").toInstant());
            } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
                throw new IllegalStateException("Stored movement is unreadable", error);
            }
        }).optional().orElseThrow(() -> ApiError.notFound("TRANSACTION_UNAVAILABLE"));
    }

    static String hash(String input) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private record Row(UUID id, String owner, Events.Transfer transfer, State state,
                       UUID correlation, UUID reversal, Instant created) {}
}
