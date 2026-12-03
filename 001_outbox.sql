CREATE TABLE outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    topic        text NOT NULL,
    payload      jsonb NOT NULL,
    published_at timestamptz
) WITH (fillfactor = 50);

CREATE INDEX outbox_published_at_brin
    ON outbox USING brin (published_at)
    WITH (pages_per_range = 16, autosummarize = on);
