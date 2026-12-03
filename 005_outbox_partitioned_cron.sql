SELECT cron.schedule(
    'outbox-ensure-parts',
    '*/2 * * * *',
    $$SELECT public.outbox_ensure_partitions(1000000, 3)$$
);

SELECT cron.schedule(
    'outbox-reap-parts',
    '*/5 * * * *',
    $$SELECT public.outbox_reap_partitions(1000000)$$
);