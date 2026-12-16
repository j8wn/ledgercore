package io.ledgercore;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
@ConditionalOnProperty(name = "lc.role", havingValue = "ledger")
class LedgerStore {
    static final UUID CASH = new UUID(0, 1);
    private final JdbcClient sql;

    LedgerStore(JdbcClient sql) {
        this.sql = sql;
    }

    @Transactional
    public UUID open(String actor, String owner, String key, long initialMinor) {
        var result = sql.sql("SELECT * FROM open_account(?,?,?,?)")
            .params(actor,owner,key,initialMinor).query().singleRow();
        if ("OPENED".equals(result.get("outcome"))) return (UUID) result.get("account");
        if ("INVALID_OPENING_BALANCE".equals(result.get("outcome"))) {
            throw ApiError.bad("INVALID_OPENING_BALANCE");
        }
        throw ApiError.conflict((String) result.get("outcome"));
    }

    String post(UUID id, String kind, UUID debit, UUID credit, long minor, String owner, UUID original) {
        return sql.sql("SELECT post_money(:id,:kind,:debit,:credit,:minor,:owner,:original)")
            .param("id", id).param("kind", kind).param("debit", debit).param("credit", credit)
            .param("minor", minor).param("owner", owner).param("original", original)
            .query(String.class).single();
    }

    Map<String, Object> account(UUID id, String principal, boolean staff) {
        return sql.sql("""
            SELECT id,owner_id,classification,currency,balance::text AS balance_minor FROM accounts
            WHERE id=? AND (owner_id=? OR ?)
            """).params(id, principal, staff).query().listOfRows().stream().findFirst()
            .orElseThrow(() -> ApiError.notFound("ACCOUNT_UNAVAILABLE"));
    }

    List<Map<String, Object>> history(UUID id, String principal, boolean staff, int limit, int offset) {
        account(id, principal, staff);
        return sql.sql("""
            SELECT j.id,j.kind,j.booked_at,j.reversal_of,e.currency,e.side,e.amount
            FROM entries e JOIN journals j ON j.id=e.journal_id JOIN accounts a ON a.id=e.account_id
            WHERE e.account_id=? AND (a.owner_id=? OR ?)
            ORDER BY j.booked_at DESC,j.id DESC LIMIT ? OFFSET ?
            """).params(id, principal, staff, limit, offset).query().listOfRows();
    }

    List<Map<String, Object>> journals(int limit, int offset) {
        return sql.sql("""
            SELECT j.id,j.kind,j.booked_at,j.reversal_of,j.period_id,e.line,e.account_id,e.currency,e.side,e.amount
            FROM journals j JOIN entries e ON j.id=e.journal_id
            WHERE j.id IN (SELECT id FROM journals ORDER BY booked_at DESC,id DESC LIMIT ? OFFSET ?)
            ORDER BY j.booked_at DESC,j.id DESC,e.line
            """).params(limit, offset).query().listOfRows();
    }

    Map<String, Object> reconcile() {
        return sql.sql("""
            WITH balances AS (
                SELECT count(*) AS accounts_checked,
                    count(*) FILTER (WHERE balance <> reconstructed) AS mismatched_balances,
                    coalesce(sum(balance) FILTER (WHERE id <> '00000000-0000-0000-0000-000000000001'),0) AS customer,
                    coalesce(sum(balance) FILTER (WHERE id = '00000000-0000-0000-0000-000000000001'),0) AS cash
                FROM balance_reconciliation
            ), invalid AS (
                SELECT count(*) AS invalid_journals FROM (
                    SELECT j.id FROM journals j LEFT JOIN entries e ON e.journal_id=j.id
                    GROUP BY j.id HAVING count(e.line)<>2 OR
                        sum(CASE WHEN e.side='DEBIT' THEN e.amount ELSE -e.amount END)<>0
                ) journal_check
            )
            SELECT accounts_checked, mismatched_balances, invalid_journals,
                mismatched_balances + invalid_journals + CASE WHEN customer<>cash THEN 1 ELSE 0 END AS discrepancies,
                customer::text AS customer_minor, cash::text AS cash_minor FROM balances CROSS JOIN invalid
            """).query().singleRow();
    }
}
