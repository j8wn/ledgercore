CREATE TABLE assessments (
    transaction_id uuid PRIMARY KEY,
    owner_id text NOT NULL,
    recipient uuid,
    amount_minor bigint NOT NULL CHECK (amount_minor>0),
    correlation_id uuid NOT NULL,
    source_event uuid NOT NULL,
    risk_score integer NOT NULL CHECK (risk_score BETWEEN 0 AND 100),
    reasons text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('APPROVE','REJECT','REVIEW')),
    rules_version text NOT NULL,
    evaluated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX assessment_owner_window ON assessments(owner_id,evaluated_at DESC);
CREATE TABLE reviews (
    transaction_id uuid PRIMARY KEY REFERENCES assessments(transaction_id),
    reviewer text NOT NULL,
    request_key text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('APPROVE','REJECT')),
    decided_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(reviewer,request_key)
);
