SELECT id, topic, payload
FROM outbox
WHERE published_at IS NULL
  AND id > 99000
ORDER BY id
LIMIT 100;
