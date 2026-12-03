CREATE TABLE outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    topic        text NOT NULL,
    payload      jsonb NOT NULL,
    published_at timestamptz
) WITH (fillfactor = 50);
