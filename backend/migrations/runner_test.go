package migrations

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestFreshDatabaseMigration(t *testing.T) {
	databaseURL := os.Getenv("MIGRATION_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("MIGRATION_TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to migration test database: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping migration test database: %v", err)
	}

	var databaseName string
	if err := pool.QueryRow(ctx, `SELECT current_database()`).
		Scan(&databaseName); err != nil {
		t.Fatalf("read database name: %v", err)
	}

	if databaseName != "smart_hiring_migration_test" {
		t.Fatalf("refusing to run migrations test against database %q", databaseName)
	}

	if err := Up(ctx, pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}

	var tablesExist bool
	err = pool.QueryRow(ctx, `
		SELECT
			to_regclass('public.schema_migrations') IS NOT NULL
			AND to_regclass('public.jobs') IS NOT NULL
			AND to_regclass('public.applications') IS NOT NULL
			AND to_regclass('public.job_changes') IS NOT NULL
	`).Scan(&tablesExist)

	if err != nil {
		t.Fatalf("verify tables: %v", err)
	}
	if !tablesExist {
		t.Fatal("one or more expected tables are missing")
	}

	var migrationCount int
	var correctVersions bool

	err = pool.QueryRow(ctx, `
		SELECT COUNT(*), COUNT(*) = 6 AND COUNT(*) FILTER (WHERE version IN (1, 2, 3, 4, 5, 6)) = 6
		FROM schema_migrations
	`).Scan(&migrationCount, &correctVersions)
	if err != nil {
		t.Fatalf("verify migration history: %v", err)
	}

	if migrationCount != 6 || !correctVersions {
		t.Fatalf("expected exactly migrations 1-6, got %d records", migrationCount)
	}

	checks := []struct {
		name string
		sql  string
	}{
		{
			name: "fk_job_changes_job",
			sql: `
				SELECT EXISTS (
					SELECT 1 FROM pg_constraint
					WHERE conname = 'fk_job_changes_job'
					  AND contype = 'f'
				)
			`,
		},
		{
			name: "chk_applications_email_lowercase",
			sql: `
				SELECT EXISTS (
					SELECT 1 FROM pg_constraint
					WHERE conname = 'chk_applications_email_lowercase'
					  AND contype = 'c'
				)
			`,
		},
		{
			name: "redundant case-insensitive email index removed",
			sql: `
				SELECT NOT EXISTS (
					SELECT 1 FROM pg_indexes
					WHERE schemaname = 'public'
					  AND indexname = 'uq_applications_job_email_ci'
				)
			`,
		},
	}

	for _, check := range checks {
		var exists bool
		if err := pool.QueryRow(ctx, check.sql).Scan(&exists); err != nil {
			t.Errorf("verify %s: %v", check.name, err)
			continue
		}
		if !exists {
			t.Errorf("migration check failed: %s", check.name)
		}
	}

	t.Log("Migrations applied and verified successfully")
}

func TestLoadMigrationsEmbedsAllVersionedSQLFiles(t *testing.T) {
	items, err := loadMigrations()
	if err != nil {
		t.Fatalf("load embedded migrations: %v", err)
	}
	wantVersions := []int64{1, 2, 3, 4, 5, 6}
	if len(items) != len(wantVersions) {
		t.Fatalf("expected %d embedded migrations, got %d", len(wantVersions), len(items))
	}
	for i, item := range items {
		if item.version != wantVersions[i] {
			t.Errorf("migration %d has version %d, want %d", i, item.version, wantVersions[i])
		}
		if item.sql == "" {
			t.Errorf("migration %s has empty SQL", item.name)
		}
	}
}
