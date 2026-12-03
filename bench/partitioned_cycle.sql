INSERT INTO public.outbox (shard_key, event_type, payload)
VALUES (
    1,
    'bench',
    jsonb_build_object('blob', (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 400)))
)
RETURNING id \gset

UPDATE public.outbox_consumer_offsets o
SET last_seen_txid = e.txid, last_seen_id = :id, updated_at = clock_timestamp()
FROM public.outbox e
WHERE o.consumer_group = 'bench' AND o.shard_key = 1 AND e.id = :id AND e.shard_key = 1;