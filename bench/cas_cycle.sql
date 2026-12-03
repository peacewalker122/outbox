SELECT outbox_ring_cas_claim('bench', decode((SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 800)), 'hex')) AS event \gset

SELECT ((:event - 1) % slot_count) + 1 AS slot FROM outbox_ring_cas_state \gset

UPDATE outbox_ring_cas SET process_state = 2 WHERE slot_id = :slot;

SELECT outbox_ring_cas_ack(:slot);
