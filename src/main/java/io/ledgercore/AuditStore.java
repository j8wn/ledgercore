package io.ledgercore;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "lc.role", havingValue = "audit")
class AuditStore implements EventHandler {
    private final JdbcClient sql;
    private final Messaging bus;

    AuditStore(JdbcClient sql, Messaging bus) {
        this.sql = sql;
        this.bus = bus;
    }

    @Override
    public void handle(Events.Event event) {
        sql.sql("""
            INSERT INTO lifecycle(event_id,transaction_id,owner_id,emitted_at,state,envelope) VALUES (?,?,?,?,?,?)
            ON CONFLICT DO NOTHING
            """).params(event.eventId(),event.transactionId(),event.payload().owner(),
                Timestamp.from(event.timestamp()),event.payload().state(),bus.encode(event)).update();
    }

    List<Map<String, Object>> history(UUID id, String owner, boolean staff, int limit, int offset) {
        return sql.sql("""
            SELECT event_id,emitted_at,state,envelope FROM lifecycle WHERE transaction_id=? AND (owner_id=? OR ?)
            ORDER BY position LIMIT ? OFFSET ?
            """).params(id, owner, staff, limit, offset).query().listOfRows();
    }
}
