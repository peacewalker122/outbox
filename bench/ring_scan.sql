SELECT slot_id, event_counter, topic, payload
FROM outbox_ring
WHERE process_state = 1
  AND event_counter = (SELECT published_upto + 1 FROM outbox_ring_state)
ORDER BY event_counter;
