CREATE TABLE lifecycle (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    transaction_id uuid NOT NULL,
    owner_id text NOT NULL,
    emitted_at timestamptz NOT NULL,
    state text NOT NULL,
    envelope text NOT NULL
);
CREATE INDEX lifecycle_lookup ON lifecycle(transaction_id,position);
