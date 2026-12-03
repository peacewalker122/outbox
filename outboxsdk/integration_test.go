package outboxsdk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSchemaBootstrapPartitions(t *testing.T) {
	pool := requireIntegration(t)
	ctx := context.Background()
	for bucket := int64(0); bucket <= 3; bucket++ {
		ok, err := partitionExists(ctx, pool, bucket)
		require.NoError(t, err)
		require.True(t, ok, "bucket %d", bucket)
	}
}

func TestEnsurePartitionsConcurrentIdempotent(t *testing.T) {
	pool := requireIntegration(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := pool.Exec(ctx, `SELECT public.outbox_ensure_partitions(1000000, 3)`)
			require.NoError(t, err)
		}()
	}
	wg.Wait()
	for bucket := int64(0); bucket <= 3; bucket++ {
		ok, err := partitionExists(ctx, pool, bucket)
		require.NoError(t, err)
		require.True(t, ok)
	}
}

func TestPartitionWatcherThresholdCreatesPartition(t *testing.T) {
	pool := freshPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err := pool.Exec(ctx, `DROP TABLE IF EXISTS public.outbox_p_1`)
	require.NoError(t, err)
	require.NoError(t, setSequence(ctx, pool, 749_999))

	consumer := NewConsumer(pool, Config{
		ConsumerGroup: "watcher-test",
		Shards:        []int16{0},
		EnableWatcher: true,
		PollInterval:  25 * time.Millisecond,
	}, func(ctx context.Context, events []Event) error { return nil })

	go func() { _ = consumer.Start(ctx) }()
	time.Sleep(200 * time.Millisecond)

	id, err := insertEvent(ctx, pool, 0, "threshold", `{"n":1}`)
	require.NoError(t, err)
	require.Equal(t, int64(750_000), id)

	require.NoError(t, waitForPartition(ctx, pool, 1, 10*time.Second))
	cancel()
}

func TestShardWorkerOrderCheckpointAndHandlerRetry(t *testing.T) {
	pool := freshPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	group := fmt.Sprintf("order-%d", time.Now().UnixNano())
	const shard int16 = 7
	for i := range 5 {
		_, err := insertEvent(ctx, pool, shard, "e", fmt.Sprintf(`{"i":%d}`, i))
		require.NoError(t, err)
	}

	var seen []Event
	var seenMu sync.Mutex
	var failOnce int32
	handler := func(ctx context.Context, events []Event) error {
		if atomic.CompareAndSwapInt32(&failOnce, 0, 1) {
			return fmt.Errorf("transient")
		}
		seenMu.Lock()
		seen = append(seen, events...)
		seenMu.Unlock()
		return nil
	}

	consumer := NewConsumer(pool, Config{
		ConsumerGroup: group,
		Shards:        []int16{shard},
		BatchSize:     10,
		PollInterval:  20 * time.Millisecond,
	}, handler)

	done := make(chan error, 1)
	go func() { done <- consumer.Start(ctx) }()

	require.Eventually(t, func() bool {
		seenMu.Lock()
		defer seenMu.Unlock()
		return len(seen) >= 5
	}, 15*time.Second, 50*time.Millisecond)
	seenMu.Lock()
	for i := 1; i < len(seen); i++ {
		require.False(t, EventBefore(seen[i], seen[i-1]))
	}
	seenMu.Unlock()

	cancel()
	<-done

	var offsetTx Xid8
	var offsetID int64
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT last_seen_txid, last_seen_id FROM public.outbox_consumer_offsets
		WHERE consumer_group = $1 AND shard_key = $2`, group, shard).Scan(&offsetTx, &offsetID))
	seenMu.Lock()
	last := seen[len(seen)-1]
	seenMu.Unlock()
	require.Equal(t, last.TxID, offsetTx)
	require.Equal(t, last.ID, offsetID)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel2()
	var resumed []Event
	consumer2 := NewConsumer(pool, Config{
		ConsumerGroup: group,
		Shards:        []int16{shard},
		BatchSize:     10,
		PollInterval:  20 * time.Millisecond,
	}, func(ctx context.Context, events []Event) error {
		resumed = append(resumed, events...)
		return nil
	})
	go func() { _ = consumer2.Start(ctx2) }()
	time.Sleep(500 * time.Millisecond)
	require.Empty(t, resumed)
	cancel2()
}

func TestSnapshotXminOrdering(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	const shard int16 = 3

	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	var lowID int64
	require.NoError(t, tx.QueryRow(ctx, `
		INSERT INTO public.outbox (shard_key, event_type, payload)
		VALUES ($1, 'low', '{}'::jsonb) RETURNING id`, shard).Scan(&lowID))

	highID, err := insertEvent(ctx, pool, shard, "high", `{}`)
	require.NoError(t, err)
	require.Greater(t, highID, lowID)

	group := fmt.Sprintf("xmin-%d", time.Now().UnixNano())
	var batches atomic.Int32
	consumer := NewConsumer(pool, Config{
		ConsumerGroup: group,
		Shards:        []int16{shard},
		BatchSize:     10,
		PollInterval:  15 * time.Millisecond,
	}, func(ctx context.Context, events []Event) error {
		batches.Add(1)
		return nil
	})

	runCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	go func() { _ = consumer.Start(runCtx) }()
	time.Sleep(800 * time.Millisecond)
	require.Zero(t, batches.Load(), "must not consume past open lower tx")

	require.NoError(t, tx.Commit(ctx))
	require.Eventually(t, func() bool { return batches.Load() > 0 }, 10*time.Second, 50*time.Millisecond)
}

func TestTxidIdOrderingSkipRepro(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	const shard int16 = 1

	_, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS side(x int)`)
	require.NoError(t, err)

	connA, err := pool.Acquire(ctx)
	require.NoError(t, err)
	connB, err := pool.Acquire(ctx)
	require.NoError(t, err)
	connC, err := pool.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		connA.Release()
		connB.Release()
		connC.Release()
	})

	txC, err := connC.Begin(ctx)
	require.NoError(t, err)
	_, err = txC.Exec(ctx, `INSERT INTO side VALUES (1)`)
	require.NoError(t, err)

	txB, err := connB.Begin(ctx)
	require.NoError(t, err)
	_, err = txB.Exec(ctx, `INSERT INTO side VALUES (2)`)
	require.NoError(t, err)

	var idA int64
	err = connA.QueryRow(ctx, `
		INSERT INTO public.outbox (shard_key, event_type, payload)
		VALUES ($1, 'A', '{}'::jsonb) RETURNING id`, shard).Scan(&idA)
	require.NoError(t, err)

	var idC int64
	err = txC.QueryRow(ctx, `
		INSERT INTO public.outbox (shard_key, event_type, payload)
		VALUES ($1, 'C', '{}'::jsonb) RETURNING id`, shard).Scan(&idC)
	require.NoError(t, err)
	require.NoError(t, txC.Commit(ctx))

	group := fmt.Sprintf("repro-%d", time.Now().UnixNano())
	var delivered []Event
	var dmu sync.Mutex
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	consumer := NewConsumer(pool, Config{
		ConsumerGroup: group,
		Shards:        []int16{shard},
		BatchSize:     10,
		PollInterval:  10 * time.Millisecond,
	}, func(ctx context.Context, events []Event) error {
		dmu.Lock()
		delivered = append(delivered, events...)
		dmu.Unlock()
		return nil
	})
	go func() { _ = consumer.Start(runCtx) }()

	require.Eventually(t, func() bool {
		dmu.Lock()
		defer dmu.Unlock()
		return len(delivered) >= 1
	}, 10*time.Second, 20*time.Millisecond)

	require.NoError(t, txB.Commit(ctx))

	require.Eventually(t, func() bool {
		dmu.Lock()
		defer dmu.Unlock()
		if len(delivered) < 2 {
			return false
		}
		types := map[string]struct{}{}
		for _, e := range delivered {
			types[e.EventType] = struct{}{}
		}
		_, a := types["A"]
		_, c := types["C"]
		return a && c
	}, 15*time.Second, 20*time.Millisecond)
	cancel()
}

func TestConcurrentRandomizedDelivery(t *testing.T) {
	pool := freshPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const shard int16 = 2
	group := fmt.Sprintf("rnd-%d", time.Now().UnixNano())
	_, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS side(x int)`)
	require.NoError(t, err)

	var committed sync.Map
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for p := range 6 {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(seed), uint64(time.Now().UnixNano())))
			conn, err := pool.Acquire(ctx)
			if err != nil {
				return
			}
			defer conn.Release()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				if rng.Float32() < 0.3 {
					tx, err := conn.Begin(ctx)
					if err != nil {
						continue
					}
					_, _ = tx.Exec(ctx, `INSERT INTO side VALUES (1)`)
					time.Sleep(time.Duration(rng.IntN(5)) * time.Millisecond)
				}
				if rng.Float32() < 0.1 {
					continue
				}
				label := fmt.Sprintf("e-%d-%d", seed, rng.Int64())
				if rng.Float32() < 0.2 {
					tx, err := conn.Begin(ctx)
					if err != nil {
						continue
					}
					var id int64
					if err := tx.QueryRow(ctx, `
						INSERT INTO public.outbox (shard_key, event_type, payload)
						VALUES ($1, $2, $3::jsonb) RETURNING id`,
						shard, label, `{}`).Scan(&id); err != nil {
						_ = tx.Rollback(ctx)
						continue
					}
					if rng.Float32() < 0.3 {
						_ = tx.Rollback(ctx)
						continue
					}
					if err := tx.Commit(ctx); err != nil {
						continue
					}
					committed.Store(id, label)
				} else {
					id, err := insertEvent(ctx, pool, shard, label, `{}`)
					if err != nil {
						continue
					}
					committed.Store(id, label)
				}
				time.Sleep(time.Duration(rng.IntN(3)) * time.Millisecond)
			}
		}(p)
	}

	var delivered []Event
	var dmu sync.Mutex
	consumer := NewConsumer(pool, Config{
		ConsumerGroup: group,
		Shards:        []int16{shard},
		BatchSize:     50,
		PollInterval:  5 * time.Millisecond,
	}, func(ctx context.Context, events []Event) error {
		dmu.Lock()
		delivered = append(delivered, events...)
		dmu.Unlock()
		return nil
	})
	go func() { _ = consumer.Start(ctx) }()

	time.Sleep(8 * time.Second)
	close(stop)
	wg.Wait()
	time.Sleep(2 * time.Second)
	cancel()

	dmu.Lock()
	defer dmu.Unlock()
	for i := 1; i < len(delivered); i++ {
		require.False(t, EventBefore(delivered[i], delivered[i-1]))
	}
	seen := map[int64]int{}
	for _, e := range delivered {
		seen[e.ID]++
		require.Equal(t, 1, seen[e.ID], "duplicate id %d", e.ID)
	}
	committed.Range(func(key, value any) bool {
		id := key.(int64)
		_, ok := seen[id]
		require.True(t, ok, "missing committed id %d", id)
		return true
	})
}

func TestReapPartitionsFullyConsumed(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	partSize := int64(10)

	require.NoError(t, resetPartitions(ctx, pool, partSize))

	var err error
	for range 5 {
		_, err = insertEvent(ctx, pool, 0, "r", `{}`)
		require.NoError(t, err)
	}
	require.NoError(t, setSequence(ctx, pool, 10))

	_, err = pool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ('g1', 0, (SELECT max(txid) FROM public.outbox WHERE shard_key=0), (SELECT max(id) FROM public.outbox WHERE shard_key=0)),
		       ('g2', 0, (SELECT max(txid) FROM public.outbox WHERE shard_key=0), (SELECT max(id) FROM public.outbox WHERE shard_key=0))`)
	require.NoError(t, err)

	var dropped int
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.outbox_reap_partitions($1)`, partSize).Scan(&dropped))
	require.Equal(t, 1, dropped)
	ok, err := partitionExists(ctx, pool, 0)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestReapPartitionsGroupBehind(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	partSize := int64(10)

	require.NoError(t, resetPartitions(ctx, pool, partSize))
	var err error
	for range 5 {
		_, err = insertEvent(ctx, pool, 0, "r", `{}`)
		require.NoError(t, err)
	}
	require.NoError(t, setSequence(ctx, pool, 10))

	var maxTx Xid8
	var maxID int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT max(txid), max(id) FROM public.outbox WHERE shard_key=0`).Scan(&maxTx, &maxID))

	_, err = pool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ('g1', 0, $1, $2), ('g2', 0, '0', 0)`,
		uint64(maxTx), maxID)
	require.NoError(t, err)

	var dropped int
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.outbox_reap_partitions($1)`, partSize).Scan(&dropped))
	require.Equal(t, 0, dropped)
	ok, err := partitionExists(ctx, pool, 0)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestReapPartitionsMissingOffsetRow(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	partSize := int64(10)

	require.NoError(t, resetPartitions(ctx, pool, partSize))
	_, err := insertEvent(ctx, pool, 5, "r", `{}`)
	require.NoError(t, err)
	require.NoError(t, setSequence(ctx, pool, 10))

	_, err = pool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ('g1', 5, (SELECT max(txid) FROM public.outbox WHERE shard_key=5), (SELECT max(id) FROM public.outbox WHERE shard_key=5)),
		       ('g2', 0, '0', 0)`)
	require.NoError(t, err)

	var dropped int
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.outbox_reap_partitions($1)`, partSize).Scan(&dropped))
	require.Equal(t, 0, dropped)
}

func TestReapPartitionsInFlightInsert(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	partSize := int64(10)

	require.NoError(t, resetPartitions(ctx, pool, partSize))
	require.NoError(t, setSequence(ctx, pool, 9))

	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	var pendingID int64
	require.NoError(t, tx.QueryRow(ctx, `
		INSERT INTO public.outbox (shard_key, event_type, payload) VALUES (0, 'pending', '{}') RETURNING id`).Scan(&pendingID))

	var dropped int
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.outbox_reap_partitions($1)`, partSize).Scan(&dropped))
	require.Equal(t, 0, dropped)
	ok, err := partitionExists(ctx, pool, 0)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, tx.Commit(ctx))
	_, err = pool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ('g1', 0, (SELECT max(txid) FROM public.outbox), (SELECT max(id) FROM public.outbox))`)
	require.NoError(t, err)

	require.NoError(t, pool.QueryRow(ctx, `SELECT public.outbox_reap_partitions($1)`, partSize).Scan(&dropped))
	require.Equal(t, 1, dropped)
	ok, err = partitionExists(ctx, pool, 0)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestInsertRoundTripFields(t *testing.T) {
	pool := freshPool(t)
	ctx := context.Background()
	id, err := insertEvent(ctx, pool, 1, "typed", `{"k":"v"}`)
	require.NoError(t, err)
	var payload json.RawMessage
	var eventType string
	err = pool.QueryRow(ctx, `SELECT event_type, payload FROM public.outbox WHERE id = $1`, id).
		Scan(&eventType, &payload)
	require.NoError(t, err)
	require.Equal(t, "typed", eventType)
}
