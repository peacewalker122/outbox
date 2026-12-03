package outboxsdk

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func BenchmarkConsumerEndToEnd(b *testing.B) {
	if integrationPool == nil {
		b.Skip("integration database not available")
	}
	ctx := context.Background()
	const shard int16 = 9
	const eventsPerRun = 500

	b.StopTimer()
	_, err := integrationPool.Exec(ctx, `SELECT public.outbox_ensure_partitions(1000000, 3)`)
	if err != nil {
		b.Fatalf("ensure partitions: %v", err)
	}
	group := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	_, _ = integrationPool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ($1, $2, '0', 0)
		ON CONFLICT (consumer_group, shard_key) DO NOTHING`,
		group, shard)

	for range b.N {
		b.StopTimer()
		_, _ = integrationPool.Exec(ctx, `DELETE FROM public.outbox WHERE shard_key = $1`, shard)
		for range eventsPerRun {
			if _, err := insertEvent(ctx, integrationPool, shard, "bench", `{}`); err != nil {
				b.Fatalf("insert: %v", err)
			}
		}
		_, _ = integrationPool.Exec(ctx, `
			UPDATE public.outbox_consumer_offsets
			SET last_seen_txid = '0', last_seen_id = 0, updated_at = now()
			WHERE consumer_group = $1 AND shard_key = $2`, group, shard)
		done := make(chan struct{})
		var totalEvents int64
		var finishOnce sync.Once
		runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		consumer := NewConsumer(integrationPool, Config{
			ConsumerGroup: group,
			Shards:        []int16{shard},
			BatchSize:     100,
			PollInterval:  5 * time.Millisecond,
		}, func(ctx context.Context, events []Event) error {
			totalEvents += int64(len(events))
			if totalEvents >= eventsPerRun {
				finishOnce.Do(func() { close(done) })
			}
			return nil
		})
		go func() { _ = consumer.Start(runCtx) }()
		consumeStart := time.Now()
		b.StartTimer()
		select {
		case <-done:
		case <-runCtx.Done():
			b.Fatalf("timeout: consumed %d want %d", totalEvents, eventsPerRun)
		}
		b.StopTimer()
		consumeDur := time.Since(consumeStart)
		cancel()
		if consumeDur > 0 {
			b.ReportMetric(float64(eventsPerRun)/consumeDur.Seconds(), "events/sec")
		}
	}
}
