package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var migrationFiles embed.FS

type migration struct {
	version int64
	name    string
	sql     string
}

const trackingTable = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
`

func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationFiles, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}

	var result []migration

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}

		name := entry.Name()
		parts := strings.SplitN(name, "_", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid migration filename: %s", name)
		}

		version, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil || version <= 0 {
			return nil, fmt.Errorf("invalid migration version: %s", name)
		}

		content, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}

		result = append(result, migration{
			version: version,
			name:    name,
			sql:     string(content),
		})
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].version < result[j].version
	})

	for i := 1; i < len(result); i++ {
		if result[i-1].version == result[i].version {
			return nil, fmt.Errorf("duplicate migration version: %d", result[i].version)
		}
	}

	return result, nil
}

func ensureTrackingTable(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, trackingTable)
	if err != nil {
		return fmt.Errorf("create migration tracking table: %w", err)
	}
	return nil
}

func Up(ctx context.Context, pool *pgxpool.Pool) error {
	if err := ensureTrackingTable(ctx, pool); err != nil {
		return err
	}
	items, err := loadMigrations()
	if err != nil {
		return err
	}

	for _, item := range items {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", item.name, err)
		}

		if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(724193821)`); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("lock migration execution: %w", err)
		}

		var exists bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, item.version).Scan(&exists)
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("check migration %s: %w", item.name, err)
		}

		if exists {
			if err := tx.Commit(ctx); err != nil {
				return fmt.Errorf("commit skipped migration %s: %w", item.name, err)
			}
			continue
		}

		if _, err = tx.Exec(ctx, item.sql); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply migration %s: %w", item.name, err)
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO schema_migrations (version, name) VALUES ($1, $2)`,
			item.version, item.name,
		)
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %s: %w", item.name, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit migration %s: %w", item.name, err)
		}
	}

	return nil
}

func Baseline(ctx context.Context, pool *pgxpool.Pool, through int64) error {
	items, err := loadMigrations()
	if err != nil {
		return err
	}

	if len(items) == 0 || through != items[len(items)-1].version {
		return fmt.Errorf("baseline must target the latest migration version")
	}

	var jobs, applications, changes bool
	err = pool.QueryRow(ctx, `
		SELECT
			to_regclass('public.jobs') IS NOT NULL,
			to_regclass('public.applications') IS NOT NULL,
			to_regclass('public.job_changes') IS NOT NULL
	`).Scan(&jobs, &applications, &changes)
	if err != nil {
		return fmt.Errorf("inspect existing schema: %w", err)
	}

	if !jobs || !applications || !changes {
		return fmt.Errorf("baseline refused: jobs, applications, and job_changes must all exist")
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin baseline: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(724193821)`); err != nil {
		return fmt.Errorf("lock baseline: %w", err)
	}

	if _, err := tx.Exec(ctx, trackingTable); err != nil {
		return fmt.Errorf("create migration tracking table: %w", err)
	}

	var count int
	if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&count); err != nil {
		return fmt.Errorf("check migration history: %w", err)
	}

	if count != 0 {
		return fmt.Errorf("baseline refused: migration history is not empty")
	}

	for _, item := range items {
		if item.version > through {
			break
		}

		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (version, name) VALUES ($1, $2)`,
			item.version, item.name,
		); err != nil {
			return fmt.Errorf("record baseline %s: %w", item.name, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit baseline: %w", err)
	}

	return nil
}
