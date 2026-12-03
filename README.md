# Outbox data model

`001_outbox.sql` is the whole schema. SDK comes later.

## Shape

- One row per event. `published_at IS NULL` means pending; a timestamp means published. No status enum, no state column.
- `id` is the primary key and the publish order. `created_at` is for observability, not sequencing.
- `fillfactor = 50` leaves room on each heap page for the one update a row ever gets.
- `published_at` has a BRIN index, not a B-tree index. BRIN reports `amsummarizing = true`, so PostgreSQL puts it in the summarized-attrs bitmap instead of the HOT-blocking bitmap. Updating `published_at` can stay HOT.

Verified on PostgreSQL 17: one `published_at` update with only the BRIN index gave `n_tup_hot_upd = 1`; adding a B-tree on `published_at` gave `n_tup_hot_upd = 0`.

## Publisher

Read a batch in `id` order and skip rows another publisher is holding:

```sql
SELECT id, topic, payload
FROM outbox
WHERE published_at IS NULL
  AND id > $1
ORDER BY id
LIMIT $2
FOR UPDATE SKIP LOCKED;
```

Mark after the broker accepts the batch:

```sql
UPDATE outbox
SET published_at = clock_timestamp()
WHERE id = ANY($1);
```

Pass the last `id` of the batch back as `$1` on the next call. `id` order matches insert order, so old ranges do not get rescanned.

## Two things to know

- HOT needs free space on the same page, not just `fillfactor`. Publish in small batches and let autovacuum prune. Measured on 100k rows: `fillfactor = 50`, 1k-row batches, `VACUUM` between batches gave 92.8% HOT updates. One bulk update gave 23.7%.
- BRIN summaries only widen. `bv_hasnulls` stays true for a range after its last NULL is updated, so `WHERE published_at IS NULL` stops skipping old ranges until the index is rebuilt. Observed on 100k rows after publishing 99%: the BRIN scan still read all 1184 heap blocks; after `REINDEX INDEX outbox_published_at_brin`, it read 0. If null-range skipping matters, schedule `REINDEX INDEX CONCURRENTLY outbox_published_at_brin` after the cleanup pass. The keyset on `id` already avoids those ranges, so this is maintenance, not a correctness issue.

## Alternative: preallocated ring

`002_outbox_ring.sql` is a second approach. It is a proposal, not a replacement.

### Shape

- `outbox_ring` has a fixed `n` rows. `slot_id` is `bigint` from `1` to `n`. `SELECT outbox_ring_init(n)` preallocates them. No row is ever inserted or deleted again.
- `slot_id` is a location, not an order. Order is `event_counter`, a monotonic `bigint` owned by `outbox_ring_state.next_event`.
- `process_state` is explicit: `0` free, `1` ready, `2` publishing, `3` published. The mutation is `event_counter` + `process_state`. `published_at` is gone.
- Payload lives in the ring row as `bytea`. No separate payload table. Large values still go to TOAST, but in the ring table itself. The SDK serializes the body; `topic` stays as a small text column.
- No index on `process_state` or `event_counter`. `n` is small; the publisher scans the ring. No index means no HOT blocker.

### Write path

`outbox_ring_claim(topic, bytea_payload)` in the SQL file does this in one transaction. It locks the singleton state row, computes `slot = ((next_event - 1) % slot_count) + 1`, and claims the slot only if its state is `0` or `3`. It writes `topic` and `bytea_payload` into the same row and increments `next_event`. Returns the event counter, or `NULL` when the ring is full. Counter and claim commit together: a full ring leaves no gap. Producer must back off on `NULL`. Slot for the returned event is `((event - 1) % slot_count) + 1`; callers need it to move the slot to `2` and ack it.

### Publish path

Single publisher, strict counter order:

```sql
SELECT slot_id, event_counter, topic, payload
FROM outbox_ring
WHERE process_state = 1
  AND event_counter = (SELECT published_upto + 1 FROM outbox_ring_state)
ORDER BY event_counter;
```

Move the slot to `2` before sending. After the broker accepts it, call `outbox_ring_ack(slot_id)`. It locks the singleton row, advances `published_upto`, and sets state `3`, or returns `NULL` if the slot is not the expected one. Claim and ack both lock the singleton row before the slot row, so they cannot deadlock.

Recovery for a publisher that died at state `2`: reset stale `2` rows to `1`, then republish. At-least-once, same as the append-only version.

### Tradeoffs

- Fixed size. No heap growth, no identity gaps, no BRIN summary to rebuild, no `fillfactor` tuning across a growing table.
- Bounded in-flight events. If publish lags more than `n` events, the producer blocks. The append-only table only blocks on disk.
- Order moves from `id` to `event_counter`. The SDK must put `event_counter` in the message envelope; consumers cannot use `slot_id` as a sequence.
- Producer serialization. Every claim updates one singleton row. Cheap for short transactions, but it is a single lock, not a sequence.
- `SKIP LOCKED` is dropped. Multiple publishers would let counter `k+1` pass counter `k`. Strict order needs one publisher, or a separate coordination design.
- TOAST churn now lands in the ring table. Rewriting a large `bytea` creates dead TOAST rows and heap versions in the same fixed-size table. Measured HOT on the ring table was 85.8% with 12.8 KB payloads. Autovacuum must keep up, and `fillfactor = 50` is doing more work than before.

### Points to settle

1. `n`: peak in-flight events times a safety factor, or a hard config value with explicit `ring full` errors?
2. `ring full`: block with retry, return an error to the caller, or drop the event?
3. Crash at state `2`: republish after a timeout, or require manual intervention?
4. Stale state `3` slots keep the last payload until reuse. Acceptable, or clear payload on publish?

## Property check

`properties/ring-slot-safety` models the ring in Quint. It checks that a live slot (`1` or `2`) never holds an event at or below the publish watermark, that event counters stay unique across slots, and that publish order is strictly increasing. `properties/ring-slot-safety/check` runs `quint typecheck` then `quint run --max-steps=20` with the rust backend. Result: `{"ok": true, "check": "ring-slot-safety"}`.

Widened once with `quint verify properties/ring-slot-safety/ring.qnt --backend=apalache --max-steps=10 --invariants event_counter_unique live_slot_unpublished publish_order_strict watermark_behind_counter`. Outcome: `NoError`, no violation found. That proof is bounded to 10 steps, not unbounded.

## pgbench

Run against throwaway `postgres:17` on port 55432. Scripts live in `bench/`. Append uses ~12.8 KB incompressible `jsonb`; both ring schemas use ~12.8 KB incompressible `bytea`. `--no-vacuum` only skips pgbench's own vacuum; autovacuum stays on.

| workload | clients | append-only | ring singleton | ring CAS |
| --- | --- | --- | --- | --- |
| write + publish, 3000 tx | 1 | 121 TPS | 71 TPS | 44 TPS |
| write only, 16000 tx | 8 | 1007 TPS | 122 TPS | 455 TPS |

After bytea, the ring table carries TOAST itself. Measured HOT on `outbox_ring` was 85.8% with 12.8 KB payloads; `outbox_ring_cas` was 100% HOT. Both ring tables reached ~225 MB after repeated payload rewrites. No separate payload table remains. Numbers come from freshly created databases; repeated runs on a bloated ring table are slower.

The singleton ring loses on throughput because claim serializes on one row. CAS removes that queue and gets closer to append under concurrency, but pays for it on single-client cycles. TOAST churn no longer moves anywhere; it lands in the ring table. Ring full still needs backpressure, and strict order still needs one publisher.

Reproduce:

```
docker run -d --name outbox-bench -e POSTGRES_HOST_AUTH_METHOD=trust -p 55432:5432 postgres:17
docker cp 001_outbox.sql outbox-bench:/tmp/001_outbox.sql
docker cp 002_outbox_ring.sql outbox-bench:/tmp/002_outbox_ring.sql
docker cp bench/. outbox-bench:/tmp/bench
docker exec outbox-bench sh -c 'createdb -U postgres bench_append && createdb -U postgres bench_ring && psql -U postgres -d bench_append -f /tmp/001_outbox.sql && psql -U postgres -d bench_ring -f /tmp/002_outbox_ring.sql'
docker exec outbox-bench pgbench -U postgres -d bench_append -f /tmp/bench/append_cycle.sql -c 1 -t 3000 --no-vacuum
docker exec outbox-bench psql -U postgres -d bench_ring -c 'SELECT outbox_ring_init(1000)'
docker exec outbox-bench pgbench -U postgres -d bench_ring -f /tmp/bench/ring_cycle.sql -c 1 -t 3000 --no-vacuum
```

### Partitioned consumer (`005_outbox_partitioned.sql`)

Per-shard delivery order is commit-safe lexicographic `(txid, id)`, not bare `id` order. The consumer polls `WHERE (txid, id) > (last_seen_txid, last_seen_id)` with `txid < pg_snapshot_xmin(pg_current_snapshot())` and checkpoints both columns. Index: `idx_outbox_shard_txid_id (shard_key, txid, id)`.

Same conditions as the append-only numbers: one `postgres:17` container, ~12.8 KB incompressible `jsonb` on the large write script, `bench/partitioned_*.sql`, autovacuum on, pgbench `--no-vacuum` without `-R` (closed-loop), fresh database per workload. Cycle inserts one row then updates `outbox_consumer_offsets` (`fillfactor = 70`) for group `bench` / shard `1`, setting `last_seen_txid` and `last_seen_id` from the inserted row.

| workload | clients | TPS | latency avg | notes |
| --- | --- | --- | --- | --- |
| append `append_cycle.sql`, 3000 tx | 1 | 132.1 | 7.57 ms | `001_outbox.sql`, same `postgres:17` container |
| partitioned `partitioned_cycle.sql`, 3000 tx | 1 | 48.0 | 20.84 ms | fresh DB, 3000/3000 ok, `(txid,id)` offset |
| append `append_write.sql`, 16000 tx | 8 | 1007 | 14.1 ms | documented baseline |
| partitioned `partitioned_write.sql`, 16000 tx | 8 | 561.0 | 14.26 ms | same container class |
| partitioned `partitioned_write_small.sql`, 16000 tx | 8 | 536.7 | 14.91 ms | large/small within ~3% → fsync-bound |

Head-to-head spot check on the same container (fresh DB each, `t=1000` / `t=2000`): append cycle **30.58** vs partitioned cycle **31.22** TPS; write-only **416.6** vs **445.7** (large) / **478.2** (small). pgbench and the Go benchmark are closed-loop (no `-R`).

Poll plan on Postgres 17 (`EXPLAIN` empty shard, all premade partitions):

```
Index Only Scan using outbox_p_N_shard_key_txid_id_idx
  Index Cond: (shard_key = 1) AND ROW(txid, id) > ROW('0'::xid8, 0) AND (txid < pg_snapshot_xmin(...))
```

`DROP TABLE` on a child partition takes `AccessExclusiveLock` on the partition; the parent `public.outbox` shows `AccessShareLock` only, so concurrent inserts into the current partition are not blocked by the drop itself. The reaper takes `AccessExclusiveLock` on the candidate child first (`lock_timeout = 100ms`) so it does not wait on uncommitted inserters.

`go test -run=^$ -bench=BenchmarkConsumerEndToEnd -benchmem -count=5 ./outboxsdk/...` (testcontainers `postgres:17-alpine`, 500 events per timed consume interval, batch 100, poll 5 ms, channel completion): **49k–51k events/sec** typical on the consume timer (`events/sec` custom metric); one outlier run at ~9.5k, mean ~42k across five passes.

Reproduce:

```
docker run -d --name outbox-bench-part -e POSTGRES_HOST_AUTH_METHOD=trust -p 55433:5432 postgres:17
docker cp 005_outbox_partitioned.sql outbox-bench-part:/tmp/005.sql
docker cp bench/. outbox-bench-part:/tmp/bench/
docker exec outbox-bench-part dropdb --if-exists bench_partitioned
docker exec outbox-bench-part createdb bench_partitioned
docker exec outbox-bench-part psql -U postgres -d bench_partitioned -f /tmp/005.sql
docker exec outbox-bench-part psql -U postgres -d bench_partitioned -c "INSERT INTO public.outbox_consumer_offsets (consumer_group,shard_key,last_seen_txid,last_seen_id) VALUES ('bench',1,'0',0);"
docker exec outbox-bench-part pgbench -U postgres -d bench_partitioned -f /tmp/bench/partitioned_cycle.sql -c 1 -t 3000 --no-vacuum
docker exec outbox-bench-part pgbench -U postgres -d bench_partitioned -f /tmp/bench/partitioned_write.sql -c 8 -t 16000 --no-vacuum
docker exec outbox-bench-part pgbench -U postgres -d bench_partitioned -f /tmp/bench/partitioned_write_small.sql -c 8 -t 16000 --no-vacuum
docker rm -f outbox-bench-part
```

## BRIN vs ring publisher scan

Same container, 1000 iterations, one client. Append: 100000 rows with 99% published, cursor at `id > 99000`. Ring: 100000 or 1000 slots preallocated and all pending after the `bytea` change, watermark at `1`. `bench/append_scan.sql` and `bench/ring_scan.sql` hold the queries.

| query | latency |
| --- | --- |
| append, documented keyset `id > 99000` | 0.117 ms |
| append, no keyset, `ORDER BY id LIMIT 100` | 5.614 ms |
| ring, `slot_count = 100000` | 8.997 ms |
| ring, `slot_count = 1000` | 0.150 ms |

The append publisher uses the primary-key index, not BRIN. `EXPLAIN` on the non-keyset query shows `Index Scan using outbox_pkey`, 37619 rows removed by filter, 1704 buffers. `REINDEX CONCURRENTLY` on the BRIN index did not change that number. BRIN's job here is to keep `published_at` out of the HOT-blocking bitmap, not to answer the publisher query. The keyset is what skips published ranges.

Ring has no index on mutable columns, so every publisher lookup scans `slot_count` rows. At 1000 slots that is 0.150 ms, close to append. At 100000 slots it is 8.997 ms, and adding an index on `process_state` would block HOT updates on the ring table. With `bytea` in the ring row, the lookup no longer joins a payload table.

Summary: append+BRIN wins on publisher scan speed and write throughput. Ring wins on bounded table size and explicit state. Ring needs small `n` or an indexed control table; BRIN needs the keyset to stay fast.

## Without BRIN

`004_outbox_nobrin.sql` is the same table with only the PK. Theory holds in measurement:

| metric | with BRIN | PK only |
| --- | --- | --- |
| cycle, 1 client, 3000 tx | 121 TPS | 128 TPS |
| HOT on `published_at` update | 100% | 100% |
| keyset scan, 100k rows, 99% published | 0.117 ms | 0.123 ms |
| total table size after cycle | 41 MB | 41 MB |

With no index on `published_at`, HOT is automatic. BRIN makes HOT possible while still having an index on that column; a B-tree would give 0% HOT. Since the documented publisher uses the PK keyset, BRIN does not answer its query. Dropping BRIN removes a small amount of index maintenance and gives a slightly higher TPS here. Keep it only if ad-hoc `published_at IS NULL` or range filters matter; expect `bv_hasnulls` to stop range skipping after a range's last NULL is published.

## Side by side

All numbers from the same `postgres:17` container, ~12.8 KB incompressible payload, autovacuum on, pgbench `--no-vacuum`.

| metric | append + BRIN | ring |
| --- | --- | --- |
| schema | `001_outbox.sql` | `002_outbox_ring.sql` |
| rows | grows per event | fixed `slot_count`, ids `1..n` |
| mutation | `published_at` once | `event_counter` + `process_state` + `bytea` on every cycle |
| order key | `id` identity | `event_counter` monotonic |
| state | NULL vs timestamp | `0` free, `1` ready, `2` publishing, `3` published |
| write+publish, 1 client | 121 TPS | 68 TPS |
| write only, 8 clients | 1007 TPS | 130 TPS |
| publisher lookup, 100k | 0.117 ms (keyset) | 8.997 ms |
| publisher lookup, 1k | not measured | 0.150 ms |
| HOT, main table | 100% | 85.8% (bytea TOAST rewrites) |
| payload storage | same row, TOAST | same ring row, TOAST |
| total size after write only | 216 MB / 16000 rows | ~225 MB / 100000 slots |
| backpressure | none until disk | `NULL` on full ring |
| maintenance | keyset required; BRIN reindex optional | autovacuum of ring TOAST; `n` sizing |

## Does the id move?

No. `slot_id` is fixed in `1..n`. Ingest moves `event_counter` only. Running six ingests against `outbox_ring_init(3)`:

```
ingest 1 -> event 1, slot_id 1
ingest 2 -> event 2, slot_id 2
ingest 3 -> event 3, slot_id 3
ingest 4 -> event 4, slot_id 1
ingest 5 -> event 5, slot_id 2
ingest 6 -> event 6, slot_id 3
```

Final rows: `(1,4,3)`, `(2,5,3)`, `(3,6,3)` for `(slot_id, event_counter, process_state)`. `next_event = 7`, `published_upto = 6`. Slot `1` held event `1`, then event `4`; its primary key never changed.

Tests: `properties/ring-slot-safety` checks that a live slot is never overwritten and counters stay unique while `next_event` advances. pgbench scripts in `bench/` exercise the same claim/ack path at load.

## Benchmark methodology

| run | setup | measured action | load | isolates | caveat |
| --- | --- | --- | --- | --- | --- |
| `append_cycle.sql` | empty outbox, stats reset | insert, then update `published_at` | 1 client, 3000 tx | full append lifecycle | one update per row, BRIN path; sequence and index inserts included |
| `ring_cycle.sql` | `outbox_ring_init(1000)`, stats reset | claim, derive slot, set state `2`, ack | 1 client, 3000 tx | full singleton ring lifecycle | extra state transition and singleton lock; event-to-slot lookup included; init excluded |
| `cas_cycle.sql` | `outbox_ring_cas_init(1000)`, sequence reset | claim, derive slot, set state `2`, ack | 1 client, 3000 tx | full CAS ring lifecycle | same extra transition; no singleton lock; init excluded |
| `append_write.sql` | empty outbox, stats reset | insert only | 8 clients, 16000 tx | parallel ingest | no publisher; table grows, so index and relation extension cost included |
| `ring_claim.sql` | `outbox_ring_init(100000)`, stats reset | claim only | 8 clients, 16000 tx | parallel claim under singleton lock | no ack; `n` above tx count to avoid full ring; preallocation excluded |
| `cas_claim.sql` | `outbox_ring_cas_init(100000)`, sequence reset | claim only | 8 clients, 16000 tx | parallel claim via per-slot CAS | no ack; sequence `nextval` included; preallocation excluded |
| `append_scan.sql` | 100000 rows, 99% published | keyset pending fetch, 100 rows | 1 client, 1000 tx | documented publisher lookup | uses PK index, not BRIN; returns 100 rows |
| `append_scan.sql` no keyset | same data | pending fetch ordered by `id`, 100 rows | 1 client, 1000 tx | cost without cursor | planner picks PK scan and filters 37619 rows; BRIN reindex did not help |
| `ring_scan.sql` | `slot_count` 100000 or 1000, all pending | watermark lookup, 1 row | 1 client, 1000 tx | ring publisher lookup | returns 1 row, not 100; full scan of `slot_count` rows; no mutable-column index |

Common conditions: one `postgres:17` container, `bench_append`, `bench_ring`, and `bench_cas` databases. Append uses ~12.8 KB incompressible `jsonb`; ring schemas use ~12.8 KB incompressible `bytea`. Both payload generators run inside the timed transaction, autovacuum is on, pgbench uses `--no-vacuum`. Ring tables were recreated before the reported runs; repeated runs on a bloated table are slower.

Not throughput benchmarks: `properties/ring-slot-safety` typecheck + bounded simulation at 20 steps, plus Apalache at 10 steps, and the six-ingest walkthrough in "Does the id move?". They test invariants and behavior, not speed.

Comparisons are directional, not strict equivalence: ring work includes an extra state update and a lock, append batch scan returns 100 rows while ring returns 1, and ring preallocation is outside the measured window.

## Why ring is slower

Isolated claim/insert, 12.8 KB `bytea`, 5000 tx at 1 client, 16000 tx at 8 clients. Clean databases:

| clients | append TPS | singleton ring TPS | CAS ring TPS |
| --- | --- | --- | --- |
| 1 | 195 | 153 | 144 |
| 8 | 1007 | 122 | 455 |

Every `outbox_ring_claim` locks the singleton `outbox_ring_state` row with `SELECT ... FOR UPDATE`. The lock is held until commit, and the TOAST write happens while it is held. Eight clients queue behind one row. `outbox_ring_ack` locks the same singleton row, so publishers join the queue. Append only takes a sequence value and inserts independent rows.

CAS removes the queue by claiming different slot rows. Eight-client throughput rises from 122 to 455 TPS. Single-client throughput stays near append; the cycle is slower because both ring designs need a second `UPDATE` to move state `1` to `2` and a lookup from event counter to slot.

With `bytea` in the ring row, TOAST work is part of the contended update. CAS no longer has a writing state that moves TOAST outside the CAS: the slot CAS writes the payload directly. That is why large payloads cost more on CAS than on the singleton ring at 1 client.

## CAS ring prototype

`003_outbox_ring_cas.sql` replaces the singleton lock with a sequence and per-slot CAS. `outbox_ring_cas_claim` takes `nextval`, computes `slot = ((event - 1) % slot_count) + 1`, and claims only if the slot is free or published. The CAS writes `topic`, `payload` (`bytea`), and state `1` in one row update. On failure it retries with `pg_sleep(random() * 0.001 * attempt)`, capped at 8 attempts, then returns `NULL`.

| workload | append | singleton ring | CAS ring |
| --- | --- | --- | --- |
| claim, 1 client, 12.8 KB | 195 TPS | 153 TPS | 144 TPS |
| claim, 8 clients, 12.8 KB | 1007 TPS | 122 TPS | 455 TPS |
| full cycle, 1 client, 12.8 KB | 121 TPS | 71 TPS | 44 TPS |

Costs: a failed CAS consumes a sequence value, so `event_counter` has gaps. Publisher must tolerate holes or track abandoned counters. A producer that stalls after reserving a counter can make a later event ready first, so strict publish order needs a wait for lower counters or consumer-side reordering on `event_counter`. The `CACHE 32` sequence also creates gaps when a backend exits. Random backoff only helps when two events map to the same slot; it cannot make same-row Postgres updates concurrent. This file is a prototype, not the recommended schema.
