package io.ledgercore;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@ConditionalOnProperty(name = "lc.role", havingValue = "fraud")
class FraudStore implements EventHandler {
    private final JdbcClient sql;
    private final Messaging bus;
    private final MeterRegistry metrics;

    FraudStore(JdbcClient sql, Messaging bus, MeterRegistry metrics) {
        this.sql = sql;
        this.bus = bus;
        this.metrics = metrics;
    }

    @Override
    public void handle(Events.Event event) {
        metrics.timer("ledgercore.fraud.duration").record(() -> evaluate(event));
    }

    private void evaluate(Events.Event event) {
        var transfer = event.payload().transfer();
        String owner = event.payload().owner();
        sql.sql("SELECT pg_advisory_xact_lock(hashtextextended(?,1))")
            .param(owner).query((rs, i) -> Boolean.TRUE).single();
        var base = sql.sql("""
            SELECT count(*) FILTER (WHERE evaluated_at > statement_timestamp()-interval '1 minute'),
                count(DISTINCT recipient) FILTER (WHERE evaluated_at > statement_timestamp()-interval '10 minutes'),
                coalesce(avg(amount_minor),0)::bigint,
                count(*) FILTER (WHERE recipient=:recipient)
            FROM assessments WHERE owner_id=:owner AND evaluated_at>statement_timestamp()-interval '30 days'
            """).param("recipient", transfer.to()).param("owner", owner)
            .query((rs, i) -> new FraudRules.Baseline(rs.getLong(1),rs.getLong(2),rs.getLong(3),rs.getLong(4))).single();
        var assessment = FraudRules.assess(transfer, base);
        int inserted = sql.sql("""
            INSERT INTO assessments(transaction_id,owner_id,recipient,amount_minor,correlation_id,source_event,
                risk_score,reasons,decision,rules_version)
            VALUES (:id,:owner,:recipient,:amount,:correlation,:source,:score,:reasons,:decision,:version)
            ON CONFLICT DO NOTHING
            """).param("id", event.transactionId()).param("owner", owner).param("recipient", transfer.to())
            .param("amount", transfer.amountMinor()).param("correlation", event.correlationId())
            .param("source", event.eventId()).param("score", assessment.score())
            .param("reasons", String.join(",", assessment.reasons())).param("decision", assessment.decision())
            .param("version", FraudRules.VERSION).update();
        if (inserted == 1) {
            bus.emit(Events.Type.DECISION, event.transactionId(), event.correlationId(), event.eventId(),
                new Events.Payload(owner, null, null, assessment.decision(), null));
        }
    }

    @Transactional
    public void review(UUID id, String reviewer, String key, String decision) {
        if (!List.of("APPROVE", "REJECT").contains(decision == null ? "" : decision)) {
            throw ApiError.bad("INVALID_REVIEW_DECISION");
        }
        var assessment = sql.sql("SELECT * FROM assessments WHERE transaction_id=? FOR UPDATE").param(id)
            .query().listOfRows().stream().findFirst().orElseThrow(() -> ApiError.notFound("ASSESSMENT_UNAVAILABLE"));
        if (!"REVIEW".equals(assessment.get("decision"))) throw ApiError.conflict("REVIEW_UNAVAILABLE");
        int inserted = sql.sql("""
            INSERT INTO reviews(transaction_id,reviewer,request_key,decision) VALUES (?,?,?,?) ON CONFLICT DO NOTHING
            """).params(id, reviewer, key, decision).update();
        if (inserted == 0) {
            boolean same = sql.sql("""
                SELECT EXISTS(SELECT 1 FROM reviews WHERE transaction_id=? AND reviewer=? AND request_key=? AND decision=?)
                """).params(id, reviewer, key, decision).query(Boolean.class).single();
            if (!same) throw ApiError.conflict("REVIEW_CONFLICT");
            return;
        }
        bus.emit(Events.Type.DECISION, id, (UUID) assessment.get("correlation_id"), (UUID) assessment.get("source_event"),
            new Events.Payload((String) assessment.get("owner_id"), null, null, decision, null));
    }

    List<Map<String, Object>> alerts(int limit, int offset) {
        return sql.sql("""
            SELECT a.transaction_id,a.risk_score,a.reasons,a.rules_version,a.evaluated_at,
                coalesce(r.decision,a.decision) AS decision
            FROM assessments a LEFT JOIN reviews r USING (transaction_id)
            WHERE a.decision<>'APPROVE' ORDER BY a.evaluated_at DESC,a.transaction_id DESC LIMIT ? OFFSET ?
            """).params(limit, offset).query().listOfRows();
    }
}
