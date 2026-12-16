CREATE TABLE posting_receipts (
    posting_id uuid PRIMARY KEY,
    request jsonb,
    outcome text NOT NULL CHECK (outcome IN ('POSTED','ORIGINAL_UNAVAILABLE','ALREADY_REVERSED',
        'INVALID_POSTING','PERIOD_CLOSED','ACCOUNT_UNAVAILABLE','CURRENCY_MISMATCH','INSUFFICIENT_FUNDS',
        'BALANCE_LIMIT','POSTING_ID_CONFLICT')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER immutable_posting_receipts BEFORE UPDATE OR DELETE ON posting_receipts
    FOR EACH ROW EXECUTE FUNCTION journal_immutable();
CREATE TRIGGER no_truncate_posting_receipts BEFORE TRUNCATE ON posting_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION journal_immutable();

-- Prior versions only retained denial outcomes in the ledger's result outbox.
CREATE TEMP TABLE legacy_posting_results ON COMMIT DROP AS
SELECT (body::jsonb #>> '{payload,postingId}')::uuid AS posting_id,
       body::jsonb #>> '{payload,outcome}' AS outcome
FROM outbox WHERE topic='lc.result.v1';

DO $$
BEGIN
    IF EXISTS (
        SELECT r.posting_id FROM legacy_posting_results r
        LEFT JOIN journals j ON j.id=r.posting_id
        WHERE r.outcome <> 'POSTING_ID_CONFLICT'
        GROUP BY r.posting_id
        HAVING count(DISTINCT r.outcome)>1
            OR bool_or(r.outcome='POSTED') IS DISTINCT FROM (max(j.id::text) IS NOT NULL)
    ) THEN
        RAISE EXCEPTION 'Legacy ledger results disagree with journal evidence. Reconcile before migrating.';
    END IF;
END
$$;

INSERT INTO posting_receipts(posting_id,outcome)
SELECT DISTINCT posting_id,outcome FROM legacy_posting_results
WHERE outcome NOT IN ('POSTED','POSTING_ID_CONFLICT');

ALTER FUNCTION post_money(uuid,text,uuid,uuid,bigint,text,uuid) RENAME TO apply_posting;

CREATE OR REPLACE FUNCTION apply_posting(
    posting_id uuid, operation text, debit_id uuid, credit_id uuid,
    minor bigint, src_owner text, original_id uuid DEFAULT NULL
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    locked_account accounts%ROWTYPE;
    debit_account accounts%ROWTYPE;
    credit_account accounts%ROWTYPE;
    debit_delta bigint;
    credit_delta bigint;
    period_start date;
    reversal_target journals%ROWTYPE;
    existing journals%ROWTYPE;
    booking_day date := (transaction_timestamp() AT TIME ZONE 'UTC')::date;
BEGIN
    SELECT * INTO existing FROM journals WHERE id=posting_id;
    IF FOUND THEN
        IF existing.kind=operation AND existing.reversal_of IS NOT DISTINCT FROM original_id AND
            (operation='REVERSAL' OR (
                EXISTS (SELECT 1 FROM entries WHERE journal_id=posting_id AND side='DEBIT'
                    AND account_id=debit_id AND amount=minor) AND
                EXISTS (SELECT 1 FROM entries WHERE journal_id=posting_id AND side='CREDIT'
                    AND account_id=credit_id AND amount=minor)
            )) THEN RETURN 'POSTED'; END IF;
        RETURN 'POSTING_ID_CONFLICT';
    END IF;

    IF operation='REVERSAL' THEN
        SELECT * INTO reversal_target FROM journals WHERE id=original_id;
        IF NOT FOUND OR reversal_target.kind='REVERSAL' THEN RETURN 'ORIGINAL_UNAVAILABLE'; END IF;
        IF EXISTS (SELECT 1 FROM journals WHERE reversal_of=original_id) THEN RETURN 'ALREADY_REVERSED'; END IF;
        SELECT account_id, amount INTO debit_id, minor FROM entries WHERE journal_id=original_id AND side='CREDIT';
        SELECT account_id INTO credit_id FROM entries WHERE journal_id=original_id AND side='DEBIT';
    END IF;

    IF minor IS NULL OR minor <= 0 OR debit_id IS NULL OR credit_id IS NULL OR debit_id=credit_id THEN
        RETURN 'INVALID_POSTING';
    END IF;

    SELECT id INTO period_start FROM periods
        WHERE booking_day >= id AND booking_day < ends_before AND NOT closed FOR SHARE;
    IF NOT FOUND THEN RETURN 'PERIOD_CLOSED'; END IF;
    -- Authorization and balance checks use the tuples returned by the locking statement.
    FOR locked_account IN
        SELECT * FROM accounts WHERE id IN (debit_id,credit_id) ORDER BY id FOR NO KEY UPDATE
    LOOP
        IF locked_account.id=debit_id THEN debit_account := locked_account;
        ELSE credit_account := locked_account;
        END IF;
    END LOOP;
    IF debit_account.id IS NULL OR credit_account.id IS NULL THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF debit_account.currency <> credit_account.currency THEN RETURN 'CURRENCY_MISMATCH'; END IF;
    IF operation='TRANSFER' AND (debit_account.owner_id IS DISTINCT FROM src_owner OR
        debit_account.classification <> 'LIABILITY' OR credit_account.classification <> 'LIABILITY')
    THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF operation='DEPOSIT' AND (debit_account.id <> '00000000-0000-0000-0000-000000000001' OR
        credit_account.classification <> 'LIABILITY') THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF operation='WITHDRAWAL' AND (credit_account.id <> '00000000-0000-0000-0000-000000000001' OR
        debit_account.classification <> 'LIABILITY' OR debit_account.owner_id IS DISTINCT FROM src_owner) THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;

    debit_delta := CASE WHEN debit_account.classification='ASSET' THEN minor ELSE -minor END;
    credit_delta := CASE WHEN credit_account.classification='LIABILITY' THEN minor ELSE -minor END;
    IF debit_account.balance::numeric + debit_delta < 0 OR credit_account.balance::numeric + credit_delta < 0
    THEN RETURN 'INSUFFICIENT_FUNDS'; END IF;
    IF debit_account.balance::numeric + debit_delta > 9223372036854775807 OR
       credit_account.balance::numeric + credit_delta > 9223372036854775807
    THEN RETURN 'BALANCE_LIMIT'; END IF;

    INSERT INTO journals(id,kind,currency,period_id,reversal_of)
        VALUES (posting_id,operation,debit_account.currency,period_start,original_id);
    INSERT INTO entries(journal_id,line,account_id,currency,side,amount) VALUES
        (posting_id,1,debit_id,debit_account.currency,'DEBIT',minor),
        (posting_id,2,credit_id,credit_account.currency,'CREDIT',minor);
    UPDATE accounts SET balance=balance + debit_delta WHERE id=debit_id;
    UPDATE accounts SET balance=balance + credit_delta WHERE id=credit_id;
    RETURN 'POSTED';
END
$$;

CREATE FUNCTION post_money(
    posting_id uuid, operation text, debit_id uuid, credit_id uuid,
    minor bigint, src_owner text, original_id uuid DEFAULT NULL
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
    fingerprint jsonb := jsonb_build_array(operation,debit_id,credit_id,minor,src_owner,original_id);
    prior posting_receipts%ROWTYPE;
    lock_key bigint;
    result text;
BEGIN
    IF posting_id IS NULL THEN RETURN 'INVALID_POSTING'; END IF;
    -- Order the real lock keys, including both identities of a reversal.
    FOR lock_key IN SELECT DISTINCT hashtextextended(identity::text,0) AS key
        FROM unnest(ARRAY[posting_id,original_id]) AS ids(identity)
        WHERE identity IS NOT NULL ORDER BY key
    LOOP
        PERFORM pg_advisory_xact_lock(lock_key);
    END LOOP;

    SELECT * INTO prior FROM posting_receipts r WHERE r.posting_id=post_money.posting_id;
    IF FOUND THEN
        IF prior.request IS NULL OR prior.request=fingerprint THEN RETURN prior.outcome; END IF;
        RETURN 'POSTING_ID_CONFLICT';
    END IF;

    IF operation IS NULL OR operation NOT IN ('TRANSFER','DEPOSIT','WITHDRAWAL','REVERSAL')
       OR src_owner IS NULL OR src_owner=''
       OR ((operation='REVERSAL') IS DISTINCT FROM (original_id IS NOT NULL))
       OR (operation='REVERSAL' AND (debit_id IS NOT NULL OR credit_id IS NOT NULL OR minor IS DISTINCT FROM 0))
    THEN
        result := 'INVALID_POSTING';
    ELSE
        result := apply_posting(posting_id,operation,debit_id,credit_id,minor,src_owner,original_id);
    END IF;
    -- A mismatching retry against a legacy journal must never pin the wrong identity.
    IF result <> 'POSTING_ID_CONFLICT' THEN
        INSERT INTO posting_receipts VALUES (posting_id,fingerprint,result);
    END IF;
    RETURN result;
END
$$;

ALTER TABLE account_requests ADD COLUMN request_actor text;
UPDATE account_requests SET request_actor=owner_id;
ALTER TABLE account_requests ALTER COLUMN request_actor SET NOT NULL;
ALTER TABLE account_requests DROP CONSTRAINT account_requests_pkey;
ALTER TABLE account_requests ADD PRIMARY KEY(request_actor,request_key);

CREATE FUNCTION open_account(actor text, target_owner text, token text, initial bigint)
RETURNS TABLE(account uuid, outcome text) LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
    proposed uuid := gen_random_uuid();
    existing account_requests%ROWTYPE;
    cash uuid := '00000000-0000-0000-0000-000000000001';
BEGIN
    IF initial IS NULL OR initial < 0 OR initial > 100000000000 THEN
        RETURN QUERY SELECT NULL::uuid, 'INVALID_OPENING_BALANCE'::text;
        RETURN;
    END IF;
    INSERT INTO account_requests(owner_id,request_actor,request_key,initial_minor,account_id)
    VALUES (target_owner,actor,token,initial,proposed)
    ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        SELECT * INTO STRICT existing FROM account_requests WHERE request_actor=actor AND request_key=token;
        IF existing.initial_minor<>initial OR existing.owner_id<>target_owner THEN
            RETURN QUERY SELECT NULL::uuid,'IDEMPOTENCY_CONFLICT'::text;
        ELSE
            RETURN QUERY SELECT existing.account_id,'OPENED'::text;
        END IF;
        RETURN;
    END IF;

    INSERT INTO accounts(id,owner_id,classification,currency) VALUES (proposed,target_owner,'LIABILITY','USD');
    IF initial>0 AND post_money(gen_random_uuid(),'DEPOSIT',cash,proposed,initial,actor,NULL)<>'POSTED' THEN
        -- Roll back the request claim, account, and posting receipt together.
        RAISE EXCEPTION 'Opening posting failed' USING ERRCODE='LC001';
    END IF;
    RETURN QUERY SELECT proposed,'OPENED'::text;
EXCEPTION WHEN SQLSTATE 'LC001' THEN
    RETURN QUERY SELECT NULL::uuid,'OPENING_POSTING_FAILED'::text;
END
$$;

REVOKE ALL ON FUNCTION apply_posting(uuid,text,uuid,uuid,bigint,text,uuid),
    post_money(uuid,text,uuid,uuid,bigint,text,uuid), open_account(text,text,text,bigint) FROM PUBLIC;

DO $$
DECLARE
    target_schema text := current_schema();
BEGIN
    EXECUTE format('ALTER FUNCTION post_money(uuid,text,uuid,uuid,bigint,text,uuid) SET search_path TO %I, pg_temp',target_schema);
    EXECUTE format('ALTER FUNCTION open_account(text,text,text,bigint) SET search_path TO %I, pg_temp',target_schema);
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='ledger_runtime') THEN
        EXECUTE format('REVOKE CREATE ON SCHEMA %I FROM PUBLIC',target_schema);
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO ledger_runtime',target_schema);
        GRANT SELECT ON accounts, entries, journals, balance_reconciliation TO ledger_runtime;
        GRANT SELECT,INSERT,UPDATE ON outbox TO ledger_runtime;
        GRANT SELECT,INSERT ON inbox TO ledger_runtime;
        EXECUTE format('GRANT USAGE ON SEQUENCE %I.outbox_sequence_seq TO ledger_runtime',target_schema);
        GRANT EXECUTE ON FUNCTION post_money(uuid,text,uuid,uuid,bigint,text,uuid),
            open_account(text,text,text,bigint) TO ledger_runtime;
    END IF;
END
$$;
