# Smart Hiring System - Development Setup

## 1. Overview

This guide describes the shared development environment for the Smart Hiring System.

The infrastructure runs through Docker Compose. Backend development uses Go on Windows.

## 2. Prerequisites

Install the following:

| Tool | Purpose |
|---|---|
| Git | Version control |
| Go | Backend development |
| Docker Desktop | Run infrastructure |
| VS Code | Code editor |
| PowerShell | Windows terminal |
| Python 3 | Optional utility and testing scripts |

Docker Desktop must be running with Linux containers enabled.

Verify installations in PowerShell:

```powershell
git --version
go version
docker --version
docker compose version
docker ps
```

## 3. Clone the Repository

```powershell
git clone https://github.com/Romio0/Smart_Hiring_IOT.git
cd Smart_Hiring_IOT
code .
```

## 4. Configure Environment Variables

Create the local environment file:

```powershell
Copy-Item .env.example .env
```

Do not commit `.env`. It contains local configuration.

## 5. Start Infrastructure

Validate the Docker Compose configuration:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml config
```

Start services:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Check service status:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml ps
```

## 6. Initialize Kafka Topics

Run:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic applications --partitions 24 --replication-factor 1 --bootstrap-server kafka:29092

docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic rescore --partitions 1 --replication-factor 1 --bootstrap-server kafka:29092
```

## 7. Verify Infrastructure

PostgreSQL:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec postgres pg_isready -U smart_hiring -d smart_hiring
```

Redis:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec redis redis-cli ping
```

Kafka:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:29092
```

## 8. Connection Configuration

When the backend runs directly on Windows:

- PostgreSQL: `localhost:5432`
- Redis: `localhost:6379`
- Kafka: `localhost:9092`

When the backend runs inside Docker Compose:

- PostgreSQL: `postgres:5432`
- Redis: `redis:6379`
- Kafka: `kafka:29092`

Do not use `localhost` to connect from one container to another.

## 9. Backend

The backend module is located in:

`backend/`

After the Go application and its dependencies are implemented, run it from the backend directory using the project's documented run command.

## 10. Stop Infrastructure

Stop containers without deleting persistent data:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml stop
```

Start them again:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml start
```

Remove containers and network while preserving named volumes:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml down
```

Avoid `down -v` unless you intentionally want to delete database and infrastructure data.

## 11. Git Workflow

Update the main branch before starting a task:

```powershell
git switch main
git pull --ff-only origin main
git switch -c feature/your-task-name
```

Work on your own branch. Push changes and open a Pull Request. Do not commit directly to `main`.

## 12. Team Rules

1. Follow the official API contract.
2. Do not commit `.env` or local secrets.
3. Do not change shared contracts without team agreement.
4. Keep Docker Compose infrastructure consistent.
5. Use separate branches for assigned tasks.
6. Test changes before opening a Pull Request.
