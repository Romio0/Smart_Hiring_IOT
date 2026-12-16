# Webhooks on TOP_CHANGED

When the top candidates of a job change, the backend sends a POST request to `WEBHOOK_URL`
with the new top list.

## Turn it on

Set `WEBHOOK_URL` and `REDIS_URL` before starting the API. If `WEBHOOK_URL` is empty, webhooks are off.

## What gets sent

```json
{
  "job_id": 2001,
  "seq": 12,
  "type": "TOP_CHANGED",
  "ts": "2026-12-16T16:45:00Z",
  "top": [
    { "rank": 1, "application_id": "a-7", "name": "Sara Ali", "score": 94.2 }
  ]
}
```

## Try it

Terminal 1:

```powershell
cd backend
go run ./cmd/webhook-receiver
```

Terminal 2:

```powershell
cd backend
$env:REDIS_URL = "redis://localhost:6379/0"
$env:WEBHOOK_URL = "http://localhost:9000/webhook"
go run ./cmd/api
```

Terminal 3:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec redis redis-cli
```

Then inside redis-cli:

```
PUBLISH job:2001:pub "{\"seq\":1,\"type\":\"TOP_CHANGED\",\"top\":[{\"rank\":1,\"application_id\":\"a-7\",\"name\":\"Sara Ali\",\"score\":94.2}],\"ts\":\"2026-12-16T16:45:00Z\"}"
```

Terminal 1 prints the webhook.
