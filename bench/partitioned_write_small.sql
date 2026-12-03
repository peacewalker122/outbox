INSERT INTO public.outbox (shard_key, event_type, payload)
VALUES (((:client_id - 1) % 8)::smallint + 1, 'bench', '{}'::jsonb);