CREATE TABLE public.outbox (
    id          BIGINT GENERATED ALWAYS AS IDENTITY,
    shard_key   SMALLINT NOT NULL,
    txid        xid8 NOT NULL DEFAULT pg_current_xact_id(),
    event_type  TEXT NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
) PARTITION BY RANGE (id);

CREATE INDEX idx_outbox_shard_txid_id ON public.outbox (shard_key, txid, id);

CREATE TABLE public.outbox_consumer_offsets (
    consumer_group   TEXT     NOT NULL,
    shard_key        SMALLINT NOT NULL,
    last_seen_txid   xid8     NOT NULL DEFAULT '0',
    last_seen_id     BIGINT   NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, shard_key)
) WITH (fillfactor = 70);

CREATE OR REPLACE FUNCTION public.outbox_notify_threshold() RETURNS trigger
    LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM pg_notify('outbox_partition_alert', NEW.id::text);
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_outbox_threshold
    AFTER INSERT ON public.outbox
    FOR EACH ROW
    WHEN (NEW.id % 1000000 IN (750000, 850000, 950000))
    EXECUTE FUNCTION public.outbox_notify_threshold();

CREATE OR REPLACE FUNCTION public.outbox_ensure_partitions(
    p_partition_size BIGINT DEFAULT 1000000,
    p_premake INT DEFAULT 3
) RETURNS INT
    LANGUAGE plpgsql
AS $$
DECLARE
    v_last_id    BIGINT;
    v_cur_bucket BIGINT;
    v_start      BIGINT;
    v_end        BIGINT;
    v_bucket     BIGINT;
    v_part_name  TEXT;
    v_created    INT := 0;
    i            INT;
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtext('outbox_partition_mgr')) THEN
        RETURN 0;
    END IF;

    SELECT COALESCE(last_value, 1)
    INTO v_last_id
    FROM pg_sequences
    WHERE schemaname = 'public' AND sequencename = 'outbox_id_seq';

    v_cur_bucket := v_last_id / p_partition_size;

    FOR i IN 0..p_premake LOOP
        v_bucket := v_cur_bucket + i;
        v_start := v_bucket * p_partition_size + 1;
        v_end := v_start + p_partition_size;
        v_part_name := format('public.outbox_p_%s', v_bucket);

        IF to_regclass(v_part_name) IS NULL THEN
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF public.outbox FOR VALUES FROM (%s) TO (%s)',
                'outbox_p_' || v_bucket::text,
                v_start,
                v_end
            );
            v_created := v_created + 1;
        END IF;
    END LOOP;

    RETURN v_created;
END;
$$;

SELECT public.outbox_ensure_partitions(1000000, 3);

CREATE OR REPLACE FUNCTION public.outbox_partition_bounds(
    p_partbound TEXT,
    OUT lo BIGINT,
    OUT hi BIGINT
) RETURNS RECORD
    LANGUAGE plpgsql
    IMMUTABLE
AS $$
BEGIN
    lo := NULL;
    hi := NULL;
    IF p_partbound ~ $re$FROM \('?(\d+)'?\).*TO \('?(\d+)'?\)$re$ THEN
        lo := (regexp_match(p_partbound, $re$FROM \('?(\d+)'?\).*TO \('?(\d+)'?\)$re$))[1]::bigint;
        hi := (regexp_match(p_partbound, $re$FROM \('?(\d+)'?\).*TO \('?(\d+)'?\)$re$))[2]::bigint;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION public.outbox_partition_fully_consumed(
    p_part_lo BIGINT,
    p_part_hi BIGINT
) RETURNS BOOLEAN
    LANGUAGE plpgsql
    STABLE
AS $$
DECLARE
    v_group_count INT;
    v_row RECORD;
    v_offset RECORD;
BEGIN
    SELECT COUNT(DISTINCT consumer_group) INTO v_group_count FROM public.outbox_consumer_offsets;
    IF v_group_count = 0 THEN
        RETURN FALSE;
    END IF;

    FOR v_row IN
        SELECT DISTINCT shard_key FROM public.outbox
        WHERE id >= p_part_lo AND id < p_part_hi
    LOOP
        FOR v_offset IN
            SELECT consumer_group FROM public.outbox_consumer_offsets
        LOOP
            IF NOT EXISTS (
                SELECT 1 FROM public.outbox_consumer_offsets o
                WHERE o.consumer_group = v_offset.consumer_group
                  AND o.shard_key = v_row.shard_key
            ) THEN
                RETURN FALSE;
            END IF;

            IF EXISTS (
                SELECT 1 FROM public.outbox o
                CROSS JOIN public.outbox_consumer_offsets off
                WHERE off.consumer_group = v_offset.consumer_group
                  AND off.shard_key = v_row.shard_key
                  AND o.shard_key = v_row.shard_key
                  AND o.id >= p_part_lo AND o.id < p_part_hi
                  AND (o.txid, o.id) > (off.last_seen_txid, off.last_seen_id)
            ) THEN
                RETURN FALSE;
            END IF;
        END LOOP;
    END LOOP;

    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION public.outbox_reap_partitions(
    p_partition_size BIGINT DEFAULT 1000000
) RETURNS INT
    LANGUAGE plpgsql
AS $$
DECLARE
    v_seq_last   BIGINT;
    v_dropped    INT := 0;
    v_lo         BIGINT;
    v_hi         BIGINT;
    v_closed     BOOLEAN;
    rec          RECORD;
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtext('outbox_reaper')) THEN
        RETURN 0;
    END IF;

    SELECT COALESCE(last_value, 1)
    INTO v_seq_last
    FROM pg_sequences
    WHERE schemaname = 'public' AND sequencename = 'outbox_id_seq';

    FOR rec IN
        SELECT c.oid, c.relname, pg_get_expr(c.relpartbound, c.oid) AS partbound
        FROM pg_class c
        JOIN pg_inherits i ON i.inhrelid = c.oid
        JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname = 'outbox' AND p.relnamespace = 'public'::regnamespace
        ORDER BY c.relname
    LOOP
        SELECT lo, hi INTO v_lo, v_hi
        FROM public.outbox_partition_bounds(rec.partbound);

        IF v_hi IS NULL THEN
            CONTINUE;
        END IF;

        v_closed := v_seq_last >= v_hi - 1;
        IF NOT v_closed THEN
            CONTINUE;
        END IF;

        BEGIN
            SET LOCAL lock_timeout = '100ms';
            EXECUTE format('LOCK TABLE %I.%I IN ACCESS EXCLUSIVE MODE', 'public', rec.relname);
        EXCEPTION
            WHEN lock_not_available THEN
                CONTINUE;
        END;

        IF NOT public.outbox_partition_fully_consumed(v_lo, v_hi) THEN
            CONTINUE;
        END IF;

        EXECUTE format('DROP TABLE %I.%I', 'public', rec.relname);
        v_dropped := v_dropped + 1;
    END LOOP;

    RETURN v_dropped;
END;
$$;