package postgres

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(ctx context.Context) (*pgxpool.Pool, error) {
	databaseURL := os.Getenv("DATABASE_URL")

	if databaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL environment variable is not set")
	}

	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse database URL: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create PostgreSQL pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	return pool, nil
}

func CheckReady(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("postgres pool is nil")
	}

	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres is not reachable: %w", err)
	}

	var ready bool

	err := pool.QueryRow(ctx, `
		SELECT
			to_regclass('public.schema_migrations') IS NOT NULL
			AND to_regclass('public.jobs') IS NOT NULL
			AND to_regclass('public.applications') IS NOT NULL
			AND to_regclass('public.job_changes') IS NOT NULL
	`).Scan(&ready)

	if err != nil {
		return fmt.Errorf("failed to check database schema: %w", err)
	}

	if !ready {
		return fmt.Errorf("database schema is not ready: required tables or migration tracking are missing")
	}

	return nil
}
