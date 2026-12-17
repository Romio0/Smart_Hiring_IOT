# Smart Hiring System

An event-driven Smart Hiring platform that evaluates job candidates, calculates suitability scores, and ranks applicants in real time.

## Technology Stack

- Backend: Go
- Database: PostgreSQL 16
- Message Broker: Apache Kafka 3.9.1
- Cache and Real-time Ranking: Redis 7
- Frontend: HTML, CSS, Vanilla JavaScript
- Infrastructure: Docker Compose
- API Contract: REST API v1
- Development Environment: Windows, PowerShell, VS Code, Docker Desktop

Python may be used for development, testing, and utility scripts. It is not the backend runtime.

## Project Structure

- `backend/`: Go backend application
- `backend/tests/`: Backend tests
- `contracts/`: Official API and shared contracts
- `frontend/`: Recruiter dashboard
- `infra/`: Docker Compose infrastructure
- `scripts/`: Development utilities (`init-kafka-topics.sh` creates the Kafka topics)
- `docs/`: Architecture and setup documentation

## API Contract

The official API specification is:

`contracts/smart-hiring-api-v1.md`

All components must follow this contract.

## Local Development

See `docs/development-setup.md` for the full setup guide. Quick start (from the project folder, with Docker Desktop running):

```powershell
Copy-Item .env.example .env
docker compose --env-file .env -f infra/docker-compose.yml up -d

cd backend
go run ./cmd/migrate
go run ./cmd/api
```

The API listens on `http://localhost:8000/api/v1`. Check it with `GET /api/v1/health`.

## Environment Variables

| Variable | Required | Purpose |
|---|---|---|
| `DATABASE_URL` | yes | PostgreSQL connection |
| `REDIS_URL` | yes | Redis connection |
| `KAFKA_BOOTSTRAP_SERVERS` | yes | Kafka brokers, comma separated |
| `PORT` | no | API port, default `8000` |
| `AUTH` | no | `1` turns on API key checks, default `0` |
| `API_KEY` | when `AUTH=1` | Value expected in the `X-API-Key` header |
| `WEBHOOK_URL` | no | Receives a POST on every `TOP_CHANGED` event. Empty means webhooks are off |

The API and `cmd/migrate` read these from `.env` automatically.

## How an Application Flows

1. `POST /jobs/{id}/applications` saves the application in PostgreSQL, reserves the e-mail and queues it in Redis, then publishes it to the Kafka `applications` topic.
2. The scoring worker reads it from Kafka, scores it and saves the score in PostgreSQL.
3. The ranking Lua script updates the Redis leaderboard and counters and publishes change events on `job:{id}:pub`.
4. The live stream (`/jobs/{id}/stream`) and the webhook both listen to that channel.

## Webhooks

Set `WEBHOOK_URL` to get a POST with the new top list every time the best candidates of a job change. To try it locally:

```powershell
cd backend
go run ./cmd/webhook-receiver
```

Then start the API with `WEBHOOK_URL=http://localhost:9000/webhook`.

## Tests

Most tests are in `backend/tests`. Tests that check private functions stay next to their code, because Go only allows that from inside the same package.

```powershell
cd backend
go test ./...
```

Some tests talk to the real PostgreSQL and Kafka, so Docker must be running and `DATABASE_URL` must be set. These tests publish messages to the `applications` topic, so reset the topic before starting the API:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --delete --topic applications --bootstrap-server kafka:29092
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic applications --partitions 24 --replication-factor 1 --bootstrap-server kafka:29092
```

## Team Members

1. Member 1: Romioo
2. Member 2: Abdelrahman Samir
3. Member 3: Mahmoud Ibrahim
4. Member 4: Mahmoud Hamada
5. Member 5: Tony Fayez
6. Member 6: Tony botros
7. Member 7: Seif Alaa
