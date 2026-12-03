package outboxsdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Xid8 uint64

type Event struct {
	ID        int64
	TxID      Xid8
	ShardKey  int16
	EventType string
	Payload   json.RawMessage
}

type Cursor struct {
	TxID Xid8
	ID   int64
}

type Handler func(ctx context.Context, events []Event) error

type Config struct {
	ConsumerGroup string
	Shards        []int16
	BatchSize     int
	PollInterval  time.Duration
	PartitionSize int64
	PremakeCount  int
	EnableWatcher bool
}

type Consumer struct {
	pool    *pgxpool.Pool
	cfg     Config
	handler Handler
}

func NewConsumer(pool *pgxpool.Pool, cfg Config, handler Handler) *Consumer {
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 500
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	if cfg.PartitionSize == 0 {
		cfg.PartitionSize = 1_000_000
	}
	if cfg.PremakeCount == 0 {
		cfg.PremakeCount = 3
	}
	return &Consumer{pool: pool, cfg: cfg, handler: handler}
}

func (c *Consumer) Start(ctx context.Context) error {
	if c.cfg.ConsumerGroup == "" {
		return errors.New("consumer group is required")
	}
	if len(c.cfg.Shards) == 0 {
		return errors.New("at least one shard is required")
	}
	if c.handler == nil {
		return errors.New("handler is required")
	}

	var wg sync.WaitGroup
	if c.cfg.EnableWatcher {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.runPartitionWatcher(ctx)
		}()
	}
	for _, shard := range c.cfg.Shards {
		wg.Add(1)
		go func(shardKey int16) {
			defer wg.Done()
			c.runShardWorker(ctx, shardKey)
		}(shard)
	}
	wg.Wait()
	return ctx.Err()
}

func (c *Consumer) runPartitionWatcher(ctx context.Context) {
	backoff := c.cfg.PollInterval
	if backoff < time.Millisecond {
		backoff = time.Millisecond
	}
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.listenOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			if !sleepCtx(ctx, backoff) {
				return
			}
			if backoff < 5*time.Second {
				backoff *= 2
				if backoff > 5*time.Second {
					backoff = 5 * time.Second
				}
			}
			continue
		}
		backoff = c.cfg.PollInterval
	}
}

func (c *Consumer) listenOnce(ctx context.Context) error {
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, "LISTEN outbox_partition_alert"); err != nil {
		return err
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nctx, cancel := context.WithTimeout(ctx, c.cfg.PollInterval)
		notif, err := conn.Conn().WaitForNotification(nctx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			return err
		}
		if notif == nil {
			continue
		}
		if _, parseErr := strconv.ParseInt(notif.Payload, 10, 64); parseErr != nil {
			return fmt.Errorf("partition alert payload: %w", parseErr)
		}
		if err := c.ensurePartitions(ctx); err != nil {
			return err
		}
	}
}

func (c *Consumer) ensurePartitions(ctx context.Context) error {
	_, err := c.pool.Exec(ctx,
		`SELECT public.outbox_ensure_partitions($1, $2)`,
		c.cfg.PartitionSize, c.cfg.PremakeCount)
	return err
}

func (c *Consumer) runShardWorker(ctx context.Context, shardKey int16) {
	for {
		if ctx.Err() != nil {
			return
		}
		cur, err := c.loadOffset(ctx, shardKey)
		if err != nil {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return
			}
			continue
		}
		events, err := c.pollBatch(ctx, shardKey, cur)
		if err != nil {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return
			}
			continue
		}
		if len(events) == 0 {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return
			}
			continue
		}
		if err := c.handler(ctx, events); err != nil {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return
			}
			continue
		}
		last := events[len(events)-1]
		if err := c.commitOffset(ctx, shardKey, Cursor{TxID: last.TxID, ID: last.ID}); err != nil {
			if !sleepCtx(ctx, c.cfg.PollInterval) {
				return
			}
			continue
		}
	}
}

func (c *Consumer) loadOffset(ctx context.Context, shardKey int16) (Cursor, error) {
	tag, err := c.pool.Exec(ctx, `
		INSERT INTO public.outbox_consumer_offsets (consumer_group, shard_key, last_seen_txid, last_seen_id)
		VALUES ($1, $2, '0', 0)
		ON CONFLICT (consumer_group, shard_key) DO NOTHING`,
		c.cfg.ConsumerGroup, shardKey)
	if err != nil {
		return Cursor{}, err
	}
	_ = tag
	var cur Cursor
	err = c.pool.QueryRow(ctx, `
		SELECT last_seen_txid, last_seen_id FROM public.outbox_consumer_offsets
		WHERE consumer_group = $1 AND shard_key = $2`,
		c.cfg.ConsumerGroup, shardKey).Scan(&cur.TxID, &cur.ID)
	return cur, err
}

func (c *Consumer) pollBatch(ctx context.Context, shardKey int16, after Cursor) ([]Event, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT id, txid, shard_key, event_type, payload
		FROM public.outbox
		WHERE shard_key = $1
		  AND (txid, id) > ($2::xid8, $3)
		  AND txid < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY txid, id ASC
		LIMIT $4`,
		shardKey, uint64(after.TxID), after.ID, c.cfg.BatchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.TxID, &e.ShardKey, &e.EventType, &e.Payload); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (c *Consumer) commitOffset(ctx context.Context, shardKey int16, cur Cursor) error {
	_, err := c.pool.Exec(ctx, `
		UPDATE public.outbox_consumer_offsets
		SET last_seen_txid = $3, last_seen_id = $4, updated_at = now()
		WHERE consumer_group = $1 AND shard_key = $2`,
		c.cfg.ConsumerGroup, shardKey, uint64(cur.TxID), cur.ID)
	return err
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		d = time.Millisecond
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
