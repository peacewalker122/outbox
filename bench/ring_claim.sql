SELECT outbox_ring_claim('bench', decode((SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 800)), 'hex'));
