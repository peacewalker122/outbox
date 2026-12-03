INSERT INTO public.outbox (shard_key, event_type, payload)
VALUES (
    ((:client_id - 1) % 8)::smallint + 1,
    'bench',
    jsonb_build_object('blob', (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 400)))
);