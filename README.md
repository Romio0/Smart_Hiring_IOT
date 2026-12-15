# Smart Hiring System

Backend implementation for the Smart Hiring API. The API contract in
`contracts/smart-hiring-api-v1.md` is the source of truth for endpoint behavior.
Team ownership and integration boundaries are described in
`Smart_Hiring_Team_Implementation_Guide.pdf` (when available in the project
workspace).

## Technology stack

- Go `1.27.4`
- PostgreSQL 16
- pgx/v5
- Docker Compose for local infrastructure

## Repository layout

```text
backend/
  cmd/
    api/                  # API server entry point
    migrate/              # Database migration runner
  internal/
    integrations/postgres # PostgreSQL connection
    models/               # Job and application models
    repositories/          # Repository interfaces and PostgreSQL implementations
  migrations/             # Versioned SQL migrations
contracts/                # API contract and related specifications
infra/                    # Local infrastructure configuration
```

## Member 2 – PostgreSQL and persistence

The current backend includes the Member 2 persistence scope:

- PostgreSQL connection support.
- Versioned migrations for `jobs`, `applications`, and `job_changes`.
- Job repositories for create, retrieve, list/search, update, close, and delete operations.
- Application repositories for persistence, retrieval, search/filtering, pagination, and decision-related updates.
- Database constraints and indexes, including job/application relationships and
  lowercase application email storage with uniqueness per job.
- Batch score persistence through the bulk writer.
- Batch application persistence for up to 1,000 applications per request, including:
  - partial acceptance of valid items;
  - idempotent handling of repeated `application_id` values;
  - duplicate-email conflict reporting;
  - request-order error reporting, capped at the first 10 item errors;
  - rejection of batches exceeding the supported item limit.
- PostgreSQL-backed repository and migration tests.

### Migration versions

| Version | Purpose |
|---|---|
| `001` | Create jobs |
| `002` | Create applications |
| `003` | Create job changes |
| `004` | Add the `job_changes.job_id` foreign key |
| `005` | Enforce lowercase application emails and case-insensitive uniqueness per job |
| `006` | Remove the redundant case-insensitive email index |

Migrations are applied by the migration runner and recorded in
`schema_migrations`. Do not edit migrations that have already been applied;
add a new numbered migration for future schema changes.

## Local setup

Configure the root `.env` file using `.env.example` as a reference. Do not commit
real credentials.

Start the infrastructure from the repository root:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Run backend commands from the `backend` directory:

```powershell
cd backend
```

Apply database migrations:

```powershell
$env:DATABASE_URL = "postgres://smart_hiring:smart_hiring_dev@127.0.0.1:5432/smart_hiring?sslmode=disable"
go run ./cmd/migrate
```

The connection string above matches the local development configuration. Use
the values from your own `.env` when they differ.

## Verification

Run these commands from `backend`:

```powershell
go test -count=1 ./...
go vet ./...
go build ./...
```

The current Member 2 changes were verified by the project owner with all three
commands passing.

## Integration boundaries and remaining work

Completion of the Member 2 persistence implementation does not mean that every
API route is end-to-end complete. The following responsibilities remain part
of cross-member integration:

- **Member 1 – HTTP/API layer:** register and implement the batch intake route,
  enforce the request-body size limit, perform HTTP-level validation, and map
  repository outcomes to the API contract response.
- **Member 4 – Kafka:** publish accepted applications and connect the intake
  flow to the Kafka workers/consumers.
- **Member 5 – Redis:** integrate the atomic email reservation and related
  Redis responsibilities into the intake flow.

The batch repository provides the persistence boundary and returns the accepted
applications for the next stage. The full Route 8 flow must still be tested
end-to-end across HTTP, Redis, Kafka, and PostgreSQL after the respective
components are integrated.

## Development notes

- Run Go commands from `backend`, where `go.mod` is located.
- Keep HTTP handlers and Kafka/Redis orchestration outside the Member 2
  repository layer.
- Preserve the API contract's response semantics when integrating other
  members' components.
- Do not delete the PostgreSQL Docker volume to resolve migration or test
  issues; inspect the database state and apply corrective migrations instead.
