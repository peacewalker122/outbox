package outboxsdk

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	integrationPool *pgxpool.Pool
	integrationDSN  string
)

func init() {
	if os.Getenv("XDG_RUNTIME_DIR") == "" {
		_ = os.Setenv("XDG_RUNTIME_DIR", fmt.Sprintf("/run/user/%d", os.Getuid()))
	}
	podmanSock := fmt.Sprintf("/run/user/%d/podman/podman.sock", os.Getuid())
	if _, err := os.Stat(podmanSock); err == nil {
		_ = os.Setenv("DOCKER_HOST", "unix://"+podmanSock)
		_ = os.Setenv("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", podmanSock)
		_ = os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("OUTBOX_SKIP_INTEGRATION") != "" {
		os.Exit(m.Run())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	container, err := postgres.Run(ctx,
		"postgres:17-alpine",
		postgres.WithDatabase("outbox"),
		postgres.WithUsername("outbox"),
		postgres.WithPassword("outbox"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(90*time.Second)),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres container: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = container.Terminate(context.Background()) }()

	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "connection string: %v\n", err)
		os.Exit(1)
	}
	integrationDSN = dsn

	if err := applySchema(ctx, dsn); err != nil {
		fmt.Fprintf(os.Stderr, "schema: %v\n", err)
		os.Exit(1)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pool: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()
	integrationPool = pool

	os.Exit(m.Run())
}

func applySchema(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	root := filepath.Join("..")
	sqlPath := filepath.Join(root, "005_outbox_partitioned.sql")
	body, err := os.ReadFile(sqlPath)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, string(body))
	return err
}

func requireIntegration(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if integrationPool == nil {
		t.Skip("integration database not available")
	}
	return integrationPool
}

func insertEvent(ctx context.Context, pool *pgxpool.Pool, shard int16, eventType string, payload string) (int64, error) {
	var id int64
	err := pool.QueryRow(ctx, `
		INSERT INTO public.outbox (shard_key, event_type, payload)
		VALUES ($1, $2, $3::jsonb)
		RETURNING id`, shard, eventType, payload).Scan(&id)
	return id, err
}

func partitionExists(ctx context.Context, pool *pgxpool.Pool, bucket int64) (bool, error) {
	var exists bool
	name := fmt.Sprintf("outbox_p_%d", bucket)
	err := pool.QueryRow(ctx, `
		SELECT to_regclass($1) IS NOT NULL`, "public."+name).Scan(&exists)
	return exists, err
}

func setSequence(ctx context.Context, pool *pgxpool.Pool, value int64) error {
	_, err := pool.Exec(ctx, `SELECT setval('public.outbox_id_seq', $1, true)`, value)
	return err
}

func resetPartitions(ctx context.Context, pool *pgxpool.Pool, partitionSize int64) error {
	_, err := pool.Exec(ctx, `
		DO $reset$
		DECLARE r RECORD;
		BEGIN
		  FOR r IN
		    SELECT c.relname
		    FROM pg_class c
		    JOIN pg_inherits i ON i.inhrelid = c.oid
		    JOIN pg_class p ON p.oid = i.inhparent
		    WHERE p.relname = 'outbox' AND p.relnamespace = 'public'::regnamespace
		  LOOP
		    EXECUTE format('DROP TABLE IF EXISTS public.%I', r.relname);
		  END LOOP;
		END
		$reset$`)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `SELECT setval('public.outbox_id_seq', 1, false)`)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `TRUNCATE public.outbox_consumer_offsets`)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `SELECT public.outbox_ensure_partitions($1, 3)`, partitionSize)
	return err
}

func waitForPartition(ctx context.Context, pool *pgxpool.Pool, bucket int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok, err := partitionExists(ctx, pool, bucket)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("partition %d not created before timeout", bucket)
}

func freshPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	require.NotEmpty(t, integrationDSN)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, integrationDSN)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}
