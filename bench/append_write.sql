INSERT INTO outbox (topic, payload)
VALUES ('bench', jsonb_build_object('blob', (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 400))));
