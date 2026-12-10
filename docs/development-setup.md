# Smart Hiring IoT – Development Environment Setup

## 1. Overview

This guide explains how to set up the shared development environment for the Smart Hiring IoT project.

All team members must follow the same setup to ensure consistent configurations and avoid integration issues.

The project infrastructure uses Docker Compose to run:

- PostgreSQL 16 – Database.
- Redis 7 – Caching and leaderboard.
- Apache Kafka 3.9.1 – Message broker.

## 2. Prerequisites

Install the following tools:

| Tool | Requirement |
|---|---|
| Git | Latest stable version |
| Python | 3.12.x |
| VS Code | Latest stable version |
| Docker Desktop | Linux Containers with WSL 2 backend |
| WSL | WSL 2 |
| Ubuntu | Ubuntu 24.04 LTS recommended |

### Windows Setup

1. Install WSL 2.
2. Install Ubuntu 24.04.
3. Install Docker Desktop.
4. Enable Docker Desktop WSL Integration for Ubuntu.
5. Install VS Code.
6. Install the VS Code WSL extension.

Open Ubuntu and verify:

```bash
git --version
python3 --version
docker --version
docker compose version
docker ps
```

## 3. Clone the Repository

Open Ubuntu Terminal:

```bash
mkdir -p ~/projects
cd ~/projects

git clone https://github.com/Romio0/Smart_Hiring_IOT.git

cd Smart_Hiring_IOT
```

Open the project:

```bash
code .
```

## 4. Configure Environment Variables

Create a local environment file:

```bash
cp .env.example .env
```

Important:

- Never commit `.env`.
- Do not upload passwords or API keys.
- `.env.example` is the shared configuration template.
- Each developer uses their own local `.env`.

## 5. Configure Python Environment

Create a virtual environment:

```bash
python3 -m venv .venv
```

Activate it:

```bash
source .venv/bin/activate
```

Install project dependencies when the backend requirements are finalized:

```bash
pip install -r backend/requirements.txt
```

## 6. Start Infrastructure Services

From the project root:

```bash
docker compose --env-file .env -f infra/docker-compose.yml config
```

Start the services:

```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Check their status:

```bash
docker compose --env-file .env -f infra/docker-compose.yml ps
```

All three services should become healthy.

## 7. Initialize Kafka Topics

Run:

```bash
chmod +x scripts/init-kafka-topics.sh

./scripts/init-kafka-topics.sh
```

The script initializes:

| Topic | Partitions |
|---|---:|
| applications | 24 |
| rescore | 1 |

The script uses `--if-not-exists` to avoid recreating existing topics.

## 8. Verify Infrastructure

### PostgreSQL

```bash
docker compose --env-file .env -f infra/docker-compose.yml exec postgres pg_isready -U smart_hiring -d smart_hiring
```

Expected result:

```text
accepting connections
```

### Redis

```bash
docker compose --env-file .env -f infra/docker-compose.yml exec redis redis-cli ping
```

Expected result:

```text
PONG
```

### Kafka

```bash
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:29092
```

Expected topics:

```text
applications
rescore
```

## 9. Connection Configuration

### Backend running directly in Ubuntu / WSL

| Service | Address |
|---|---|
| PostgreSQL | localhost:5432 |
| Redis | localhost:6379 |
| Kafka | localhost:9092 |

Use the corresponding host connection variables in `.env`.

### Backend running inside Docker

| Service | Address |
|---|---|
| PostgreSQL | postgres:5432 |
| Redis | redis:6379 |
| Kafka | kafka:29092 |

Use the corresponding Docker connection variables in `.env`.

**Important:** Do not use `localhost` to connect to another container from inside a Docker container.

## 10. Stop Infrastructure

To stop services without deleting persistent data:

```bash
docker compose --env-file .env -f infra/docker-compose.yml stop
```

To start them again:

```bash
docker compose --env-file .env -f infra/docker-compose.yml start
```

To remove containers and networks while preserving named volumes:

```bash
docker compose --env-file .env -f infra/docker-compose.yml down
```

**Never use `docker compose down -v` unless you intentionally want to delete all project infrastructure data.**

## 11. Git Workflow

Before starting a task:

```bash
git switch main
git pull --ff-only origin main
git switch -c feature/your-task-name
```

After completing the task:

```bash
git add .
git commit -m "feat: describe your task"
git push -u origin feature/your-task-name
```

Create a Pull Request to merge your branch into `main`.

Do not commit directly to `main`.

## 12. Team Rules

1. Every developer must use the shared environment configuration.
2. Never commit `.env` or local virtual environments.
3. Never change shared API contracts without team agreement.
4. Each task must have a GitHub Issue.
5. Each task must have its own feature branch.
6. All changes must be submitted through Pull Requests.
7. Keep Docker Compose configuration consistent across the team.

---

**Project:** Smart Hiring IoT

**Environment:** Shared Local Development Environment

**Infrastructure:** PostgreSQL + Redis + Apache Kafka