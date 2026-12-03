CREATE TABLE outbox_ring_state (
    singleton      boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    slot_count     bigint NOT NULL CHECK (slot_count > 0),
    next_event     bigint NOT NULL DEFAULT 1 CHECK (next_event > 0),
    published_upto bigint NOT NULL DEFAULT 0 CHECK (published_upto >= 0 AND published_upto < next_event)
);

CREATE TABLE outbox_ring (
    slot_id       bigint PRIMARY KEY,
    event_counter bigint NOT NULL CHECK (event_counter >= 0),
    process_state smallint NOT NULL CHECK (process_state BETWEEN 0 AND 3),
    topic         text NOT NULL DEFAULT '',
    payload       bytea NOT NULL DEFAULT ''::bytea,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp()
) WITH (fillfactor = 50);

CREATE FUNCTION outbox_ring_init(bigint) RETURNS void
LANGUAGE sql AS $$
    TRUNCATE outbox_ring, outbox_ring_state;
    INSERT INTO outbox_ring_state (singleton, slot_count) VALUES (true, $1);
    INSERT INTO outbox_ring (slot_id, event_counter, process_state, topic, payload)
    SELECT g, 0, 0, '', ''::bytea FROM generate_series(1, $1) AS g;
$$;

CREATE FUNCTION outbox_ring_claim(p_topic text, p_payload bytea) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    v_event bigint;
    v_slots bigint;
    v_slot  bigint;
BEGIN
    SELECT next_event, slot_count INTO v_event, v_slots
    FROM outbox_ring_state WHERE singleton FOR UPDATE;

    v_slot := ((v_event - 1) % v_slots) + 1;

    UPDATE outbox_ring
    SET event_counter = v_event,
        process_state = 1,
        topic = p_topic,
        payload = p_payload,
        updated_at = clock_timestamp()
    WHERE slot_id = v_slot AND process_state IN (0, 3);

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    UPDATE outbox_ring_state
    SET next_event = v_event + 1
    WHERE singleton;

    RETURN v_event;
END;
$$;

CREATE FUNCTION outbox_ring_ack(p_slot bigint) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    v_event bigint;
BEGIN
    SELECT published_upto + 1 INTO v_event
    FROM outbox_ring_state WHERE singleton FOR UPDATE;

    UPDATE outbox_ring
    SET process_state = 3,
        updated_at = clock_timestamp()
    WHERE slot_id = p_slot
      AND event_counter = v_event
      AND process_state = 2;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    UPDATE outbox_ring_state
    SET published_upto = v_event
    WHERE singleton;

    RETURN v_event;
END;
$$;
