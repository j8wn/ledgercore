CREATE TABLE periods (
    id date PRIMARY KEY,
    ends_before date NOT NULL CHECK (ends_before > id),
    closed boolean NOT NULL DEFAULT false,
    EXCLUDE USING gist (daterange(id, ends_before, '[)') WITH &&)
);
INSERT INTO periods(id, ends_before) VALUES ('2020-01-01', '2100-01-01');

CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    owner_id text,
    classification text NOT NULL CHECK (classification IN ('ASSET','LIABILITY')),
    currency text NOT NULL CHECK (currency = 'USD'),
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0),
    UNIQUE (id, currency),
    CHECK ((classification = 'LIABILITY') = (owner_id IS NOT NULL))
);
INSERT INTO accounts(id, classification, currency)
VALUES ('00000000-0000-0000-0000-000000000001', 'ASSET', 'USD');

CREATE TABLE journals (
    id uuid PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('TRANSFER','DEPOSIT','WITHDRAWAL','REVERSAL')),
    currency text NOT NULL CHECK (currency = 'USD'),
    period_id date NOT NULL REFERENCES periods(id),
    booked_at timestamptz NOT NULL DEFAULT now(),
    reversal_of uuid UNIQUE REFERENCES journals(id),
    creating_xact xid8 NOT NULL DEFAULT pg_current_xact_id(),
    UNIQUE (id, currency),
    CHECK ((kind = 'REVERSAL') = (reversal_of IS NOT NULL))
);

CREATE TABLE entries (
    journal_id uuid NOT NULL,
    line smallint NOT NULL CHECK (line IN (1,2)),
    account_id uuid NOT NULL,
    currency text NOT NULL,
    side text NOT NULL CHECK (side IN ('DEBIT','CREDIT')),
    amount bigint NOT NULL CHECK (amount > 0),
    PRIMARY KEY (journal_id, line),
    UNIQUE (journal_id, side),
    UNIQUE (journal_id, account_id),
    FOREIGN KEY (journal_id, currency) REFERENCES journals(id,currency),
    FOREIGN KEY (account_id, currency) REFERENCES accounts(id,currency)
);
CREATE INDEX entries_account_history ON entries(account_id,journal_id);

CREATE FUNCTION journal_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Journal records are immutable' USING ERRCODE = '23514';
END
$$;
CREATE TRIGGER immutable_entries BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION journal_immutable();
CREATE TRIGGER immutable_journals BEFORE UPDATE OR DELETE ON journals
    FOR EACH ROW EXECUTE FUNCTION journal_immutable();
CREATE TRIGGER no_truncate_entries BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION journal_immutable();
CREATE TRIGGER no_truncate_journals BEFORE TRUNCATE ON journals
    FOR EACH STATEMENT EXECUTE FUNCTION journal_immutable();

CREATE FUNCTION check_entry_xact() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM journals WHERE id=NEW.journal_id AND creating_xact=pg_current_xact_id()) THEN
        RAISE EXCEPTION 'Journal is sealed' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER entry_xact BEFORE INSERT ON entries FOR EACH ROW EXECUTE FUNCTION check_entry_xact();

CREATE FUNCTION check_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM entries WHERE journal_id=NEW.id
        GROUP BY journal_id HAVING count(*)=2 AND
        sum(CASE WHEN side='DEBIT' THEN amount ELSE -amount END)=0) THEN
        RAISE EXCEPTION 'Journal must contain equal debit and credit' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END
$$;
CREATE CONSTRAINT TRIGGER balanced_journal AFTER INSERT ON journals
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_balanced();

CREATE TABLE account_requests (
    owner_id text NOT NULL,
    request_key text NOT NULL,
    initial_minor bigint NOT NULL,
    account_id uuid NOT NULL REFERENCES accounts(id) DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY(owner_id,request_key)
);

-- Each posting call owns two account locks in UUID order and all writes stay in one transaction.
CREATE FUNCTION post_money(
    posting_id uuid, operation text, debit_id uuid, credit_id uuid,
    minor bigint, src_owner text, original_id uuid DEFAULT NULL
) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    debit_account accounts%ROWTYPE;
    credit_account accounts%ROWTYPE;
    debit_delta bigint;
    credit_delta bigint;
    period_start date;
    reversal_target journals%ROWTYPE;
    existing journals%ROWTYPE;
    booking_day date := (transaction_timestamp() AT TIME ZONE 'UTC')::date;
BEGIN
    -- Serialize even disjoint account tuples for the same posting identity.
    PERFORM pg_advisory_xact_lock(hashtextextended(coalesce(original_id,posting_id)::text, 0));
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
    PERFORM id FROM accounts WHERE id IN (debit_id, credit_id) ORDER BY id FOR UPDATE;
    SELECT * INTO debit_account FROM accounts WHERE id=debit_id;
    SELECT * INTO credit_account FROM accounts WHERE id=credit_id;
    IF debit_account.id IS NULL OR credit_account.id IS NULL THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF debit_account.currency <> credit_account.currency THEN RETURN 'CURRENCY_MISMATCH'; END IF;
    IF operation='TRANSFER' AND (debit_account.owner_id IS DISTINCT FROM src_owner OR
        debit_account.classification <> 'LIABILITY' OR credit_account.classification <> 'LIABILITY')
    THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF operation='DEPOSIT' AND (debit_account.classification <> 'ASSET' OR
        credit_account.classification <> 'LIABILITY') THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;
    IF operation='WITHDRAWAL' AND (credit_account.classification <> 'ASSET' OR
        debit_account.owner_id IS DISTINCT FROM src_owner) THEN RETURN 'ACCOUNT_UNAVAILABLE'; END IF;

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

CREATE VIEW balance_reconciliation AS
SELECT a.id, a.currency, a.balance,
    coalesce(sum(CASE
        WHEN a.classification='ASSET' AND e.side='DEBIT' THEN e.amount
        WHEN a.classification='LIABILITY' AND e.side='CREDIT' THEN e.amount
        ELSE -e.amount END),0) AS reconstructed
FROM accounts a LEFT JOIN entries e ON e.account_id=a.id
GROUP BY a.id;
