CREATE TABLE transfers (
    id uuid PRIMARY KEY,
    owner_id text NOT NULL,
    request_key text NOT NULL,
    request_hash text NOT NULL,
    request_body text NOT NULL,
    state text NOT NULL CHECK (state IN ('RECEIVED','VALIDATED','RISK_PENDING','RISK_APPROVED',
        'REVIEW_REQUIRED','PROCESSING','POSTED','COMPLETED','REJECTED','FAILED','REVERSAL_PENDING','REVERSED')),
    correlation_id uuid NOT NULL,
    reversal_id uuid,
    last_outcome text,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(owner_id, request_key)
);
CREATE INDEX transfers_recent ON transfers(created_at DESC,id DESC);
CREATE INDEX transfers_pending ON transfers(state) WHERE state IN
    ('RISK_PENDING','REVIEW_REQUIRED','PROCESSING','REVERSAL_PENDING');

CREATE TABLE reversal_requests (
    owner_id text NOT NULL,
    request_key text NOT NULL,
    transaction_id uuid NOT NULL REFERENCES transfers(id),
    posting_id uuid NOT NULL UNIQUE,
    PRIMARY KEY(owner_id,request_key)
);
