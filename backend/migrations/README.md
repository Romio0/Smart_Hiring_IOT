
# Database Migrations

The project uses a custom Go migration runner.

## Prerequisites

Set the database connection string:

PowerShell:

```powershell
$env:DATABASE_URL = "postgres://smart_hiring:smart_hiring_dev@127.0.0.1:5432/smart_hiring"
```

## Apply migrations

For a fresh database:

```powershell
go run ./cmd/migrate
```

The runner applies pending SQL migrations in version order.

## Existing database baseline

For an existing database that already contains the schema from migrations 001–003:

```powershell
go run ./cmd/migrate -baseline=3
```

This records the existing migration history without executing the SQL files.

Only use baseline after verifying that the existing schema matches all migration files.

## Check migration history

```powershell
docker exec infra-postgres-1 psql -U smart_hiring -d smart_hiring -c "SELECT version, name, applied_at FROM schema_migrations ORDER BY version;"
```

## Important

- Never use baseline on an empty database.
- Do not manually rerun migrations already recorded.
- Each new migration must have a unique sequential version.
- Migration SQL and its tracking record are committed in the same transaction.
