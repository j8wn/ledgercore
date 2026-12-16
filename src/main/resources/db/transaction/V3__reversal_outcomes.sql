ALTER TABLE reversal_requests ADD COLUMN outcome text;
WITH evidence AS (
    SELECT DISTINCT ON (posting_id) posting_id,outcome FROM (
        SELECT sequence,(body::jsonb #>> '{payload,postingId}')::uuid AS posting_id,
            body::jsonb #>> '{payload,outcome}' AS outcome
        FROM outbox WHERE topic='lc.lifecycle.v1' AND body::jsonb #>> '{payload,state}' IN ('COMPLETED','REVERSED')
    ) records WHERE posting_id IS NOT NULL AND outcome IS NOT NULL
    ORDER BY posting_id,sequence DESC
)
UPDATE reversal_requests r SET outcome=e.outcome FROM evidence e WHERE e.posting_id=r.posting_id;

UPDATE reversal_requests r SET outcome=CASE
    WHEN t.reversal_id=r.posting_id AND t.state='REVERSED' THEN 'POSTED'
    ELSE 'LEGACY_UNKNOWN' END
FROM transfers t WHERE t.id=r.transaction_id AND r.outcome IS NULL AND
    NOT (t.state='REVERSAL_PENDING' AND t.reversal_id IS NOT DISTINCT FROM r.posting_id);
