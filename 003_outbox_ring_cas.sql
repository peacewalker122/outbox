CREATE SEQUENCE outbox_ring_cas_event_seq AS bigint START 1 CACHE 32;

CREATE TABLE outbox_ring_cas_state (
    singleton  boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    slot_count bigint NOT NULL CHECK (slot_count > 0)
);

CREATE TABLE outbox_ring_cas (
    slot_id       bigint PRIMARY KEY,
    event_counter bigint NOT NULL DEFAULT 0,
    process_state smallint NOT NULL DEFAULT 0 CHECK (process_state BETWEEN 0 AND 3),
    topic         text NOT NULL DEFAULT '',
    payload       bytea NOT NULL DEFAULT ''::bytea
) WITH (fillfactor = 50);

CREATE FUNCTION outbox_ring_cas_init(bigint) RETURNS void
LANGUAGE sql AS $$
    TRUNCATE outbox_ring_cas, outbox_ring_cas_state;
    INSERT INTO outbox_ring_cas_state (singleton, slot_count) VALUES (true, $1);
    INSERT INTO outbox_ring_cas (slot_id, event_counter, process_state, topic, payload)
    SELECT g, 0, 0, '', ''::bytea FROM generate_series(1, $1) AS g;
$$;

CREATE FUNCTION outbox_ring_cas_claim(p_topic text, p_payload bytea) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    v_event   bigint;
    v_slot    bigint;
    v_slots   bigint;
    v_attempt int := 0;
BEGIN
    SELECT slot_count INTO v_slots FROM outbox_ring_cas_state WHERE singleton;

    LOOP
        v_event := nextval('outbox_ring_cas_event_seq');
        v_slot := ((v_event - 1) % v_slots) + 1;

        UPDATE outbox_ring_cas
        SET event_counter = v_event,
            process_state = 1,
            topic = p_topic,
            payload = p_payload
        WHERE slot_id = v_slot
          AND process_state IN (0, 3)
        RETURNING slot_id INTO v_slot;

        IF FOUND THEN
            EXIT;
        END IF;

        v_attempt := v_attempt + 1;
        IF v_attempt >= 8 THEN
            RETURN NULL;
        END IF;

        PERFORM pg_sleep(random() * 0.001 * v_attempt);
    END LOOP;

    RETURN v_event;
END;
$$;

CREATE FUNCTION outbox_ring_cas_ack(p_slot bigint) RETURNS void
LANGUAGE sql AS $$
    UPDATE outbox_ring_cas
    SET process_state = 3
    WHERE slot_id = p_slot AND process_state = 2;
$$;
