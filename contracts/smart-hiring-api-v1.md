# Smart Hiring API - Reference (v1)

This is the **fixed contract** for the service. Any implementation (Python, Node, Go, Java...) must expose
exactly these routes, request bodies and responses so that `scripts/simulator.py` and `scripts/watch.py`
work against it unchanged. `scripts/mock_server.py` is an executable reference of every rule below.

The flow: a recruiter **creates a job** -> thousands of candidates **apply with a CV** -> the system **stores** each
application, **scores** it against the job (0-100), **ranks** all candidates and shows the ranking **live** on a
dashboard, with the best match always on top.

- **Base URL:** `http://<host>:<port>/api/v1`
- **Dashboard (HTML, not JSON):** `http://<host>:<port>/dashboard/{job_id}`
- **Format:** JSON (`Content-Type: application/json`), UTF-8 (except route 7: `multipart/form-data`, and route 14: `text/event-stream`)
- **Times:** ISO 8601, UTC. A missing timezone suffix is treated as UTC (`2025-02-01T20:00:00` = `2025-02-01T20:00:00Z`)
- **Auth (optional):** if the server is started with `AUTH=1`, recruiter routes (everything except routes 6, 7, 8) require
  header `X-API-Key: <key>`; otherwise `401 UNAUTHORIZED`. Disabled by default so test scripts run without setup.

## Route table

| # | Method | Path | Purpose | Success |
|---|--------|------|---------|---------|
| 1 | `POST`   | `/jobs` | Create a job (requirements + scoring weights) | `201` |
| 2 | `GET`    | `/jobs` | List jobs (filter by status, paginated) | `200` |
| 3 | `GET`    | `/jobs/{job_id}` | Full job view with live counters | `200` |
| 4 | `PATCH`  | `/jobs/{job_id}` | Change requirements/weights -> new version, everyone is re-scored | `200` |
| 5 | `POST`   | `/jobs/{job_id}/close` | Stop accepting applications | `200` |
| 6 | `POST`   | `/jobs/{job_id}/applications` | Apply with a CV (JSON) -> Kafka `applications` | `202` |
| 7 | `POST`   | `/jobs/{job_id}/applications/upload` | Apply with a CV **file** (PDF/DOCX/TXT) | `202` |
| 8 | `POST`   | `/jobs/{job_id}/applications/batch` | Apply **many** candidates in one request -> Kafka | `202` |
| 9 | `GET`    | `/applications/{application_id}` | One application: score, rank, breakdown, decision | `200` |
| 10 | `GET`   | `/jobs/{job_id}/applications` | Search / filter all applications (paginated) | `200` |
| 11 | `PATCH` | `/applications/{application_id}/decision` | Shortlist / reject / hire | `200` |
| 12 | `GET`   | `/jobs/{job_id}/leaderboard` | **Ranking**, best match first (hot path, served from Redis) | `200` |
| 13 | `GET`   | `/jobs/{job_id}/changes` | Live change feed, cursor based (for polling scripts) | `200` |
| 14 | `GET`   | `/jobs/{job_id}/stream` | Same feed as Server-Sent Events (for the dashboard) | `200` |
| 15 | `GET`   | `/jobs/{job_id}/stats` | Analytics: funnel, score histogram, skill coverage | `200` |
| 16 | `POST`  | `/jobs/{job_id}/rescore` | Force a full re-score (normally automatic) | `202` |
| 17 | `DELETE`| `/jobs/{job_id}` | Delete job and all its applications (test cleanup) | `200` |
| 18 | `GET`   | `/health` | Liveness / dependency check | `200` |
| 19 | `GET`   | `/stats` | Global ingest counters (used while load testing) | `200` |

Routes 1, 6 and 12 are the core three (create job, apply with CV, get ranking).
The rest are additions needed to update requirements, see *why* someone scored what they did, work with the ranking
as a recruiter, watch it live, and load test.

---

## Common types

### Job status
`OPEN` -> `CLOSED`. Applications are only accepted while `OPEN` (and before `closes_at`, if set).

### Application states
Two independent fields:

| Field | Values | Meaning |
|-------|--------|---------|
| `processing_status` | `QUEUED` -> `SCORED` (or `FAILED`) | Pipeline state. `QUEUED` right after `202`. `FAILED` = CV unreadable. |
| `decision` | `NEW`, `SHORTLISTED`, `REJECTED`, `HIRED` | Recruiter decision. Default `NEW`. Never changes the score. |

### Education levels
`NONE`=0, `HIGH_SCHOOL`=1, `BACHELOR`=2, `MASTER`=3, `PHD`=4.

### Skill names
Always compared **normalized**: lower-case, trimmed, then alias table applied to both job and candidate side.
Minimum alias table every implementation must support:

| Alias | Canonical |
|-------|-----------|
| `js` | `javascript` |
| `ts` | `typescript` |
| `k8s` | `kubernetes` |
| `postgres` | `postgresql` |
| `node`, `node.js`, `nodejs` | `nodejs` |
| `golang` | `go` |
| `c#`, `csharp` | `csharp` |

### JobView (routes 2, 3)
```json
{
  "job_id": 2001,
  "title": "Senior Backend Engineer",
  "description": "Build high-throughput event pipelines...",
  "location": "Cairo",
  "remote": true,
  "required_skills": [
    { "name": "python", "weight": 5, "must_have": true },
    { "name": "kafka",  "weight": 3, "must_have": false },
    { "name": "redis",  "weight": 2, "must_have": false }
  ],
  "nice_to_have_skills": ["docker", "kubernetes"],
  "min_years_experience": 3,
  "min_education": "BACHELOR",
  "weights": { "skills": 0.50, "experience": 0.20, "education": 0.10, "text_similarity": 0.20 },
  "top_n": 10,
  "blind_review": false,
  "closes_at": null,
  "status": "OPEN",
  "version": 1,
  "counters": { "received": 12873, "scored": 12850, "knocked_out": 412, "shortlisted": 5 },
  "change_seq": 12911,
  "created_at": "2025-02-01T09:00:00Z",
  "updated_at": "2025-02-01T09:14:31Z"
}
```

### ApplicationView (routes 9, 10)
```json
{
  "application_id": "run1-2001-000042",
  "job_id": 2001,
  "candidate": { "name": "Sara Ali", "email": "sara.ali@example.com", "phone": "+20100000000", "location": "Cairo" },
  "skills": ["python", "redis", "docker"],
  "years_experience": 5,
  "education": "MASTER",
  "processing_status": "SCORED",
  "score": 71.5,
  "rank": 12,
  "breakdown": { "skills": 0.67, "experience": 1.0, "education": 1.0, "text_similarity": 0.4 },
  "matched_skills": ["python", "redis", "docker"],
  "missing_skills": ["kafka", "kubernetes"],
  "knocked_out": false,
  "decision": "NEW",
  "job_version": 1,
  "scored_version": 1,
  "applied_at": "2025-02-01T09:12:05Z",
  "scored_at": "2025-02-01T09:12:05Z"
}
```
`score`, `rank`, `breakdown` and `scored_at` are `null` while `processing_status` is `QUEUED`.
`rank` is the **current** position in the leaderboard and can change at any time; it is `null` when `knocked_out`.

### Application (input to routes 6, 8, and the Kafka message)

| Field | Type | Required | Notes |
|-------|------|----------|-------|
| `application_id` | string | recommended | Client-generated, unique (e.g. `"<run>-<job_id>-<n>"`). Used for idempotency. Server generates a UUID if omitted. |
| `candidate.name` | string | yes | 1-120 chars |
| `candidate.email` | string | yes | Valid e-mail. **One application per e-mail per job** (case-insensitive) |
| `candidate.phone` | string | optional | |
| `candidate.location` | string | optional | |
| `cv_text` | string | yes | Plain text of the CV, max 100 000 chars |
| `skills` | string[] | optional | Declared skills. **If present they are used as the candidate's skills** (deterministic, used by tests). If omitted, the server extracts skills from `cv_text` by whole-word matching against the job's skill names and aliases |
| `years_experience` | number | optional | 0-60. If omitted, extracted from `cv_text` (best effort, e.g. "5 years"), else 0 |
| `education` | string | optional | One of the education levels. If omitted, extracted from `cv_text`, else `NONE` |
| `submitted_at` | ISO 8601 | optional | Server fills it if missing. Never used for ordering except as tie-break (see ranking rules) |

Structured fields (`skills`, `years_experience`, `education`) always take precedence over anything extracted from `cv_text`.

### Scoring (the whole formula - every implementation must follow it)

`score` is a number 0-100, rounded to 2 decimals:

```
score = 100 * ( w.skills          * skills
              + w.experience      * experience
              + w.education       * education
              + w.text_similarity * text_similarity )
```

| Component | Range | Definition |
|-----------|-------|------------|
| `skills` | 0-1 | `0.85 * required_fraction + 0.15 * nice_fraction` (if the job has no nice-to-have skills: `skills = required_fraction`) |
| `required_fraction` | 0-1 | sum of `weight` of matched required skills / sum of `weight` of all required skills |
| `nice_fraction` | 0-1 | matched nice-to-have skills / all nice-to-have skills |
| `experience` | 0-1 | `min(1, years_experience / min_years_experience)`; `1` if `min_years_experience` is 0. Extra years are **not** rewarded |
| `education` | 0-1 | `min(1, level(candidate) / level(min_education))`; `1` if `min_education` is `NONE` |
| `text_similarity` | 0-1 | Similarity between the job `description` + skills and `cv_text`. Implementation-defined (reference: TF-IDF cosine). **Tests must not assert its exact value** |

Default `weights`: skills 0.50, experience 0.20, education 0.10, text_similarity 0.20. They must sum to 1.0 (+-0.001),
else `422 INVALID_WEIGHTS`. A job with `"text_similarity": 0` is **fully deterministic**; the simulator uses such jobs
to verify the ranking exactly.

**Knock-out:** if any required skill with `must_have: true` is missing, the application is `knocked_out: true`.
It is still stored and scored (so the recruiter can see why) but it is **not in the leaderboard** unless
`include_knocked_out=true`.

**Worked example** (job from the `JobView` above, weights default, candidate as in `ApplicationView`, `text_similarity = 0.4`):

```
required_fraction = (5 + 2) / (5 + 3 + 2) = 0.70        (python, redis matched; kafka missing)
nice_fraction     = 1 / 2                 = 0.50        (docker matched)
skills            = 0.85*0.70 + 0.15*0.50 = 0.67
experience        = min(1, 5/3)           = 1.0
education         = min(1, 3/2)           = 1.0         (MASTER vs BACHELOR)
score = 100 * (0.50*0.67 + 0.20*1.0 + 0.10*1.0 + 0.20*0.4) = 71.5
```

### Ranking order
Leaderboard order is: `score` **descending**, then `applied_at` **ascending** (earlier applicant wins a tie),
then `application_id` ascending. `rank` is the 1-based position in that order. Test scripts compare **score
sequences** (not ids) when several candidates share a score.

### Change event (routes 13, 14 and Redis `job:{id}:changes`)

| Field | Type | Notes |
|-------|------|-------|
| `seq` | int | Per-job counter, starts at 1, strictly increasing, assigned by the server |
| `type` | string | One of the types below |
| `ts` | ISO 8601 | |
| other fields | | depend on `type` |

| Type | Extra fields | Emitted when |
|------|--------------|--------------|
| `APPLICATION_SCORED` | `application_id`, `score`, `rank`, `knocked_out` | A candidate was scored (or re-scored) |
| `TOP_CHANGED` | `top`: array of `{rank, application_id, name, score}` (length `top_n`) | The top-N set **or order** changed. This is the "best candidate right now" signal. May be coalesced to at most one per 100 ms, but the **last** one always reflects the final top-N |
| `DECISION_CHANGED` | `application_id`, `decision` | Recruiter used route 11 |
| `JOB_UPDATED` | `version` | Route 4 changed requirements or weights |
| `RESCORE_COMPLETED` | `version`, `rescored` | Every application now has `scored_version == version` |
| `JOB_CLOSED` | | Route 5 |

`APPLICATION_SCORED` events are **not** coalesced: there is exactly one per scored application per job version.

### Processing rules (the consumer must follow these)

1. **Idempotent by `application_id`.** A repeated `application_id` is ignored: counters, histogram and ranking are never
   incremented twice. The API answers such a replay with `202` and `"duplicate": true`.
2. **One application per e-mail per job.** A *different* `application_id` with an e-mail that already applied
   (case-insensitive) is rejected with `409 DUPLICATE_APPLICATION`. The check is atomic in Redis (`HSETNX` on `job:{id}:emails`),
   so it holds even when thousands of requests race.
3. **Versioned scores.** Every score carries `job_version`. A score replaces the stored one only if its version is
   **higher or equal**; a slow worker holding an old job version can never overwrite a newer score.
4. **Rescoring.** `PATCH /jobs/{id}` that changes `required_skills`, `nice_to_have_skills`, `min_years_experience`,
   `min_education`, `weights` or `description` increments `version` and triggers a re-score of every application
   (Kafka topic `rescore`). The leaderboard converges; while rescoring, entries may carry mixed `scored_version`s.
   Changing only `title`, `top_n`, `closes_at`, `blind_review` does **not** bump the version.
5. **Ranking is atomic.** Writing the score, updating the sorted set, histogram, counters and appending the change event
   happens in one Lua script, so a reader never sees a score without its rank.
6. **Decisions do not affect scoring or ranking** (a rejected candidate keeps their rank unless filtered).
7. **Kafka partition key is `application_id`** (not `job_id`): one hot job with 100k applicants must spread over all
   partitions. Ranking writes are commutative (sorted set), so ordering across applications does not matter.
8. **After `202`, the application is immediately readable.** The API writes a `QUEUED` stub to Redis before answering,
   so `GET /applications/{id}` never returns 404 for an accepted application.
9. **Blind review.** If the job has `blind_review: true`, leaderboard and change events replace `name` with
   `"Candidate <application_id>"` and never include e-mail/phone. Route 9 and 10 still return full data to recruiters.

### Error format
Every non-2xx response:
```json
{ "status": "error", "code": "JOB_NOT_FOUND", "message": "job not found" }
```

| HTTP | `code` | When |
|------|--------|------|
| 400 | `VALIDATION_ERROR` / `INVALID_JSON` / `INVALID_BODY` | Malformed request |
| 401 | `UNAUTHORIZED` | `AUTH=1` and missing/wrong `X-API-Key` |
| 404 | `JOB_NOT_FOUND` / `APPLICATION_NOT_FOUND` | Unknown id |
| 409 | `JOB_ALREADY_EXISTS` | `POST /jobs` with an existing id |
| 409 | `DUPLICATE_APPLICATION` | Same e-mail already applied to this job with a different `application_id` |
| 409 | `JOB_CLOSED` | Applying to a `CLOSED` job or after `closes_at` |
| 413 | `BATCH_TOO_LARGE` | More than 1000 applications in a batch |
| 413 | `CV_TOO_LARGE` | `cv_text` > 100 000 chars or uploaded file > 5 MB |
| 415 | `UNSUPPORTED_CV_TYPE` | Upload that is not PDF, DOCX or TXT |
| 422 | `INVALID_APPLICATION` / `INVALID_EMAIL` / `INVALID_SKILLS` / `INVALID_EDUCATION` / `INVALID_EXPERIENCE` | Application fails validation |
| 422 | `INVALID_JOB` / `INVALID_WEIGHTS` / `INVALID_DECISION` | Job or decision fails validation |
| 429 | `RATE_LIMITED` | More than 20 requests/s from one IP on routes 6 and 7 (route 8 is exempt). Header `Retry-After` is set |
| 503 | `UNAVAILABLE` | Kafka / Redis / DB unreachable |

---

## 1. Create job

`POST /api/v1/jobs`

```json
{
  "job_id": 2001,
  "title": "Senior Backend Engineer",
  "description": "Build high-throughput event pipelines with Kafka and Redis.",
  "location": "Cairo",
  "remote": true,
  "required_skills": [
    { "name": "python", "weight": 5, "must_have": true },
    { "name": "kafka",  "weight": 3 },
    { "name": "redis",  "weight": 2 }
  ],
  "nice_to_have_skills": ["docker", "kubernetes"],
  "min_years_experience": 3,
  "min_education": "BACHELOR",
  "weights": { "skills": 0.5, "experience": 0.2, "education": 0.1, "text_similarity": 0.2 },
  "top_n": 10,
  "blind_review": false,
  "closes_at": "2025-03-01T00:00:00"
}
```

| Field | Required | Default / limits |
|-------|----------|------------------|
| `job_id` | yes | int, client-chosen, unique |
| `title`, `description` | yes | title 1-200 chars |
| `required_skills` | yes | 1-30 items; `weight` int 1-5 (default 1); `must_have` default `false` |
| `nice_to_have_skills` | no | 0-30 strings |
| `min_years_experience` | no | 0 |
| `min_education` | no | `NONE` |
| `weights` | no | defaults above, must sum to 1 |
| `top_n` | no | 10 (1-100): size of the `top` array in `TOP_CHANGED` |
| `blind_review`, `remote`, `location`, `closes_at` | no | `false`, `false`, `null`, `null` |

**201 Created**
```json
{ "status": "created", "job_id": 2001, "version": 1 }
```
Initial state: `status OPEN`, all counters `0`, `change_seq 0`. Errors: `400`, `409`, `422`.

```bash
curl -X POST http://localhost:8000/api/v1/jobs -H 'Content-Type: application/json' \
  -d '{"job_id":2001,"title":"Backend Engineer","description":"Kafka and Redis pipelines","required_skills":[{"name":"python","weight":5,"must_have":true},{"name":"kafka","weight":3}],"min_years_experience":3,"min_education":"BACHELOR"}'
```

## 2. List jobs

`GET /api/v1/jobs?status=open&limit=50&offset=0`

| Query | Default | Values |
|-------|---------|--------|
| `status` | `all` | `all`, `open`, `closed` |
| `limit` | 50 | 1-500 |
| `offset` | 0 | >= 0 |

**200**
```json
{ "total": 2, "limit": 50, "offset": 0, "jobs": [ { "...JobView": "sorted by job_id" } ] }
```

## 3. Get job

`GET /api/v1/jobs/{job_id}` -> **200** JobView, or **404**.

## 4. Update job

`PATCH /api/v1/jobs/{job_id}` - body holds only the fields to change (same shapes as route 1; `job_id` cannot change).

```json
{ "required_skills": [ { "name": "python", "weight": 5, "must_have": true }, { "name": "go", "weight": 4 } ] }
```
**200**
```json
{ "status": "updated", "job_id": 2001, "version": 2, "rescoring": true }
```
`rescoring` is `false` if the version did not change (see processing rule 4). Errors: `400`, `404`, `422`.

## 5. Close job

`POST /api/v1/jobs/{job_id}/close` -> **200** `{ "status": "closed", "job_id": 2001 }`. Idempotent. Applications already
accepted (`202`) are still scored; new ones get `409 JOB_CLOSED`.

## 6. Apply (JSON)

`POST /api/v1/jobs/{job_id}/applications` - body is one Application.

```json
{
  "application_id": "run1-2001-000042",
  "candidate": { "name": "Sara Ali", "email": "sara.ali@example.com", "location": "Cairo" },
  "cv_text": "Backend engineer, 5 years. Python, Redis, Docker. MSc Computer Science...",
  "skills": ["python", "redis", "docker"],
  "years_experience": 5,
  "education": "MASTER"
}
```
**202 Accepted** `{ "status": "accepted", "application_id": "run1-2001-000042" }`

A replay of the same `application_id` returns `202 { "status": "accepted", "application_id": "...", "duplicate": true }`.

202 means "validated, e-mail reserved, published to Kafka", **not** "already scored". Scoring is normally visible within
milliseconds to a few seconds under load. Errors: `400`, `404`, `409`, `413`, `422`, `429`, `503`.

Minimal body (everything else extracted from the CV text):
```json
{ "candidate": { "name": "Omar Hassan", "email": "omar@example.com" }, "cv_text": "Python developer, 4 years with Kafka..." }
```

## 7. Apply (CV file)

`POST /api/v1/jobs/{job_id}/applications/upload` - `multipart/form-data`

| Part | Required | Notes |
|------|----------|-------|
| `cv` | yes | PDF, DOCX or TXT, max 5 MB. Text is extracted, then handled exactly like `cv_text` |
| `name`, `email` | yes | |
| `phone`, `location`, `application_id` | no | |

**202** same as route 6. An unreadable file is accepted and later gets `processing_status: FAILED`.
Errors: `404`, `409`, `413`, `415`, `422`.

```bash
curl -X POST http://localhost:8000/api/v1/jobs/2001/applications/upload \
  -F cv=@sara_cv.pdf -F name='Sara Ali' -F email=sara.ali@example.com
```

## 8. Apply many (batch)

`POST /api/v1/jobs/{job_id}/applications/batch` - up to 1000 applications per request (body limit 20 MB).
This is the route that makes thousands of applicants per second possible (e.g. 10 requests/s x 500 applications).

```json
{ "applications": [ { "...Application": "" }, { "...Application": "" } ] }
```
**202 Accepted**
```json
{ "status": "accepted", "accepted": 497, "duplicates": 1, "rejected": 2,
  "errors": [ { "index": 17, "code": "DUPLICATE_APPLICATION" }, { "index": 301, "code": "INVALID_EMAIL" } ] }
```
`accepted` counts new applications; `duplicates` counts idempotent replays (same `application_id`), they are **not**
errors. Valid applications are published even when others in the same batch are rejected. `errors` lists at most the first 10.
Request-level errors (`404 JOB_NOT_FOUND`, `409 JOB_CLOSED`, `413 BATCH_TOO_LARGE`) reject the whole batch.

## 9. Get application

`GET /api/v1/applications/{application_id}` -> **200** ApplicationView, or **404**.
`rank` is computed live from the sorted set.

## 10. Search applications

`GET /api/v1/jobs/{job_id}/applications?decision=all&processing_status=all&min_score=0&skill=python&q=sara&sort=score&limit=50&offset=0`

| Query | Default | Values |
|-------|---------|--------|
| `decision` | `all` | `all`, `new`, `shortlisted`, `rejected`, `hired` |
| `processing_status` | `all` | `all`, `queued`, `scored`, `failed` |
| `min_score` | 0 | 0-100 |
| `skill` | - | Candidate must have this skill. Repeatable (`skill=python&skill=kafka` = both) |
| `knocked_out` | `all` | `all`, `true`, `false` |
| `q` | - | Case-insensitive substring of name or e-mail |
| `sort` | `score` | `score` (ranking order), `applied_at`, `name` |
| `limit` / `offset` | 50 / 0 | 1-500 / >= 0 |

**200**
```json
{ "job_id": 2001, "total": 812, "limit": 50, "offset": 0, "applications": [ { "...ApplicationView": "" } ] }
```
Served from the database (not the hot path); `total` is exact.

## 11. Set decision

`PATCH /api/v1/applications/{application_id}/decision`
```json
{ "decision": "SHORTLISTED", "note": "strong Kafka background" }
```
**200** `{ "status": "updated", "application_id": "run1-2001-000042", "decision": "SHORTLISTED" }`
Emits `DECISION_CHANGED`. Errors: `404`, `422 INVALID_DECISION`.

## 12. Leaderboard (the ranking)

`GET /api/v1/jobs/{job_id}/leaderboard?limit=20&offset=0&min_score=0&decision=all&skill=&include_knocked_out=false&include=breakdown`

| Query | Default | Values |
|-------|---------|--------|
| `limit` | 20 | 1-500 |
| `offset` | 0 | >= 0 |
| `min_score` | 0 | 0-100 |
| `decision` | `all` | `all`, `new`, `shortlisted`, `rejected`, `hired` (`all` includes rejected) |
| `skill` | - | Repeatable filter, see route 10 |
| `include_knocked_out` | `false` | `true` appends knocked-out candidates after the ranked ones (they have `rank: null`) |
| `include` | - | `breakdown` adds `breakdown`, `matched_skills`, `missing_skills` to each entry |

Served from Redis sorted set (`ZREVRANGE`), so it stays fast with 100k+ candidates.

**200**
```json
{
  "job_id": 2001,
  "job_version": 1,
  "change_seq": 12911,
  "generated_at": "2025-02-01T09:14:31Z",
  "total_received": 12873,
  "total_scored": 12850,
  "total_ranked": 12438,
  "limit": 3, "offset": 0,
  "entries": [
    { "rank": 1, "application_id": "run1-2001-009311", "name": "Mona Fathy", "score": 96.0, "decision": "NEW", "scored_version": 1 },
    { "rank": 2, "application_id": "run1-2001-000977", "name": "Karim Nabil", "score": 95.5, "decision": "SHORTLISTED", "scored_version": 1 },
    { "rank": 3, "application_id": "run1-2001-004120", "name": "Lina Samir", "score": 95.5, "decision": "NEW", "scored_version": 1 }
  ]
}
```
`total_ranked` = scored and not knocked out. `change_seq` lets a client know which change feed position this
snapshot corresponds to (take the snapshot, then continue from `after_seq=change_seq` without gaps).

```bash
curl 'http://localhost:8000/api/v1/jobs/2001/leaderboard?limit=5&include=breakdown'
```

## 13. Change feed (polling)

`GET /api/v1/jobs/{job_id}/changes?after_seq=0&limit=100&types=TOP_CHANGED,JOB_UPDATED`

Returns Change events ordered by `seq`. Use `after_seq` as a cursor to poll for new events only. `types` is an optional
comma-separated filter (the cursor still advances over filtered-out events: use `next_seq`). Redis keeps the last
10 000 events per job; an older cursor gets the oldest available ones and `"truncated": true`.

**200**
```json
{
  "job_id": 2001,
  "next_seq": 12914,
  "truncated": false,
  "changes": [
    { "seq": 12912, "type": "APPLICATION_SCORED", "application_id": "run1-2001-013001", "score": 97.5, "rank": 1, "knocked_out": false, "ts": "2025-02-01T09:14:32Z" },
    { "seq": 12913, "type": "TOP_CHANGED", "ts": "2025-02-01T09:14:32Z",
      "top": [ { "rank": 1, "application_id": "run1-2001-013001", "name": "Nour Adel", "score": 97.5 },
               { "rank": 2, "application_id": "run1-2001-009311", "name": "Mona Fathy", "score": 96.0 } ] }
  ]
}
```

## 14. Live stream (SSE)

`GET /api/v1/jobs/{job_id}/stream` -> `200`, `Content-Type: text/event-stream`

Each Change event is sent as one SSE message; `id:` is the change `seq` and `event:` is the change `type`:
```
id: 12913
event: TOP_CHANGED
data: {"seq":12913,"type":"TOP_CHANGED","top":[...],"ts":"2025-02-01T09:14:32Z"}
```
- Reconnecting with header `Last-Event-ID: <seq>` (or `?after_seq=`) replays missed events - no gaps.
- A comment line `: ping` is sent every 15 s as heartbeat.
- `?types=TOP_CHANGED,APPLICATION_SCORED` filters events.
- Every 1 s a `STATS` event (not stored in the feed, no `seq`) carries `{received, scored, queued, per_sec}` for the dashboard header.

The dashboard at `/dashboard/{job_id}` uses routes 12, 14 and 15 only.

## 15. Job analytics

`GET /api/v1/jobs/{job_id}/stats` -> **200**
```json
{
  "job_id": 2001,
  "funnel": { "received": 12873, "queued": 23, "scored": 12850, "failed": 0, "knocked_out": 412,
              "shortlisted": 5, "rejected": 40, "hired": 0 },
  "score_histogram": { "0-10": 120, "10-20": 480, "20-30": 1190, "30-40": 2210, "40-50": 2901, "50-60": 2400,
                       "60-70": 1700, "70-80": 900, "80-90": 400, "90-100": 149 },
  "score": { "avg": 47.3, "p50": 46.5, "p90": 71.0, "max": 97.5 },
  "skill_coverage": [ { "skill": "python", "candidates": 9100, "fraction": 0.7083 },
                      { "skill": "kafka",  "candidates": 3050, "fraction": 0.2374 } ],
  "most_missing_required": [ { "skill": "kafka", "missing": 9800 } ],
  "applications_per_minute": 640,
  "scored_per_sec": 1980
}
```
Histogram buckets are `[lo, hi)` except the last, which includes 100. `skill_coverage` covers every skill named by the job.
Counts are maintained incrementally in Redis (not recomputed per request).

## 16. Force rescore

`POST /api/v1/jobs/{job_id}/rescore` -> **202** `{ "status": "accepted", "job_id": 2001, "version": 2 }`
Re-scores everything with the current version (e.g. after changing the text-similarity model). Emits `RESCORE_COMPLETED` when done.

## 17. Delete job

`DELETE /api/v1/jobs/{job_id}` -> **200** `{ "status": "deleted", "job_id": 2001, "applications_deleted": 12873 }`
Removes the job, all its applications, Redis keys and change feed. Used by test scripts to clean up.

## 18. Health

`GET /api/v1/health` -> `200 { "status": "ok", "time": "..." }`.
A real implementation should return `503` if Kafka, Redis or the DB is unreachable.

## 19. Stats

`GET /api/v1/stats` -> `200`
```json
{ "applications_received": 51000, "applications_scored": 50120, "applications_duplicate": 0,
  "applications_rejected": 12, "applications_failed": 0, "queue_lag": 880,
  "applications_per_sec": 9874, "scored_per_sec": 2210, "requests": 1574, "jobs": 3, "sse_clients": 2, "uptime_sec": 13.3 }
```
`queue_lag` = published to Kafka minus scored. Compare `applications_received` with what the simulator reports as
accepted to detect lost applications; the system is healthy when `queue_lag` returns to 0 after the load stops.

---

## Kafka contract

| Item | Value |
|------|-------|
| Topic `applications` | One Application + `job_id` + `received_at` |
| Key | `application_id` (spreads one hot job across all partitions) |
| Partitions | 24 recommended (1 consumer instance per partition at most) |
| Producer | `acks=1`, `linger.ms=5`, `compression.type=lz4`, batching on |
| Consumer group | `scoring-workers` |
| Topic `rescore` | `{ "job_id": 2001, "version": 2 }`, key `job_id`, 1 coordinator consumer that fans out `applications` re-score messages |

Value is the Application JSON exactly as defined above, plus `"job_id"` and `"received_at"`. CV text is kept in the message,
so `max.message.bytes` must be at least 256 KB.

## Redis keys

| Key | Type | Content | TTL |
|-----|------|---------|-----|
| `job:{id}` | hash | `title, status, version, requirements (json), weights (json), top_n, blind_review, closes_at, change_seq, received, scored, failed, knocked_out, queued` | none; 7 d after `CLOSED` |
| `job:{id}:rank` | zset | member `application_id`, composite score encoding (score desc, applied_at asc, id asc) | same |
| `job:{id}:emails` | hash | `lower(email)` -> `application_id` (`HSETNX` = atomic duplicate check) | same |
| `job:{id}:changes` | list | last 10 000 Change events (JSON), ordered by `seq` | same |
| `job:{id}:hist` | hash | score bucket -> count | same |
| `job:{id}:skills` | hash | skill -> number of candidates having it | same |
| `job:{id}:top` | string | JSON of the last emitted top-N (to detect `TOP_CHANGED`) | same |
| `app:{application_id}` | hash | `job_id, name, email, score, breakdown, matched, missing, knocked_out, decision, processing_status, scored_version, applied_at, scored_at` | same as job |
| `jobs:ids` | set | all known job ids (cheap existence check) | none |
| `jobs:open` | set | ids of `OPEN` jobs | none |
| channel `job:{id}:pub` | pub/sub | every new Change event, fan-out for SSE clients | - |

Apply a scoring result in **one Lua script** (version check, zset update, histogram move, counters, change events, top-N
comparison) so readers never see half an update.

## Database schema (PostgreSQL)

```sql
CREATE TABLE jobs (
  job_id        BIGINT PRIMARY KEY,
  title         VARCHAR(200) NOT NULL,
  description   TEXT         NOT NULL,
  location      VARCHAR(120) NULL,
  remote        BOOLEAN      NOT NULL DEFAULT FALSE,
  requirements  JSONB        NOT NULL,                 -- required_skills, nice_to_have_skills, min_years, min_education
  weights       JSONB        NOT NULL,
  top_n         SMALLINT     NOT NULL DEFAULT 10,
  blind_review  BOOLEAN      NOT NULL DEFAULT FALSE,
  status        VARCHAR(10)  NOT NULL DEFAULT 'OPEN',  -- OPEN | CLOSED
  version       INT          NOT NULL DEFAULT 1,
  closes_at     TIMESTAMPTZ  NULL,
  created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE applications (
  application_id    VARCHAR(64) PRIMARY KEY,           -- idempotency
  job_id            BIGINT       NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
  name              VARCHAR(120) NOT NULL,
  email             VARCHAR(254) NOT NULL,             -- stored lower-case
  phone             VARCHAR(40)  NULL,
  location          VARCHAR(120) NULL,
  cv_text           TEXT         NOT NULL,
  cv_sha256         CHAR(64)     NOT NULL,             -- detects identical CVs sent under different e-mails
  skills            TEXT[]       NOT NULL DEFAULT '{}',
  years_experience  NUMERIC(4,1) NOT NULL DEFAULT 0,
  education         VARCHAR(12)  NOT NULL DEFAULT 'NONE',
  processing_status VARCHAR(8)   NOT NULL DEFAULT 'QUEUED', -- QUEUED | SCORED | FAILED
  score             NUMERIC(5,2) NULL,
  breakdown         JSONB        NULL,
  matched_skills    TEXT[]       NULL,
  missing_skills    TEXT[]       NULL,
  knocked_out       BOOLEAN      NOT NULL DEFAULT FALSE,
  decision          VARCHAR(12)  NOT NULL DEFAULT 'NEW',
  decision_note     TEXT         NULL,
  scored_version    INT          NULL,
  applied_at        TIMESTAMPTZ  NOT NULL,
  scored_at         TIMESTAMPTZ  NULL,
  UNIQUE (job_id, email)                               -- last line of defence for rule 2
);
CREATE INDEX idx_app_rank ON applications (job_id, score DESC, applied_at ASC) WHERE knocked_out = FALSE;
CREATE INDEX idx_app_decision ON applications (job_id, decision);

CREATE TABLE job_changes (
  job_id  BIGINT      NOT NULL,
  seq     BIGINT      NOT NULL,
  type    VARCHAR(24) NOT NULL,
  payload JSONB       NOT NULL,
  ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, seq)
);
```
Scores are written to `applications` in batches (about once per second per worker, bulk `UPDATE ... FROM (VALUES ...)`),
never row by row. `APPLICATION_SCORED` rows are **not** persisted in `job_changes` (too many); only `TOP_CHANGED`,
`DECISION_CHANGED`, `JOB_UPDATED`, `RESCORE_COMPLETED`, `JOB_CLOSED` are. (MongoDB alternative: `jobs` and `applications`
collections, unique compound index on `{job_id, email}`.)

---

## Performance targets (what the load test checks)

| Target | Value |
|--------|-------|
| Ingest (route 8, 500 per request) | >= 5 000 applications/s sustained |
| Scoring | >= 2 000 applications/s per worker group; 50 000 applications fully scored within 30 s after the last `202` |
| `GET /leaderboard?limit=20` | p99 < 50 ms while ingesting |
| Live latency | A new best candidate appears in `TOP_CHANGED` < 2 s after its `202` |
| Loss | 0 lost applications: `received == scored + failed` once `queue_lag == 0` |

## What the test scripts do

**`scripts/simulator.py`** - load + correctness test
1. `POST /jobs` with a deterministic job (`text_similarity` weight 0) and a random `job_id`.
2. Generate N candidates (default 20 000) with random skills / years / education and a **locally computed expected score**
   using the formula above. Include on purpose: ~1% replays of the same `application_id`, ~1% same e-mail with a new
   `application_id` (expect `DUPLICATE_APPLICATION`), ~1% invalid e-mails, a few candidates missing a `must_have` skill.
3. Send them through route 8 with several threads (batches of 500) and measure accepted/s.
4. Wait until `GET /stats` shows `queue_lag == 0` and `GET /jobs/{id}` shows `scored + failed == accepted`.
5. **Verify:** `leaderboard?limit=500` score sequence equals the locally expected top 500; no knocked-out candidate is ranked;
   sample 100 `GET /applications/{id}` and compare `score` and `breakdown`; histogram sums to `total_scored`.
6. `PATCH /jobs/{id}` (change a skill weight), wait for `RESCORE_COMPLETED`, verify the ranking again with the new formula.
7. Send a "star" candidate who matches 100% and assert it shows as rank 1 in `TOP_CHANGED` within 2 s.
8. `POST /close`, assert `409 JOB_CLOSED` on a new application, then `DELETE /jobs/{id}`.

**`scripts/watch.py`** - live terminal dashboard
Polls `GET /leaderboard?limit=10` and `GET /changes?after_seq=` (or follows `/stream`) and redraws: top 10 with scores,
the current best candidate highlighted, ingest rate, queue lag and the score histogram.
`python scripts/watch.py --job 2001 --top 10`

## Ideas not in v1 (easy to add later)

Webhooks on `TOP_CHANGED`; semantic (embedding) similarity instead of TF-IDF; per-skill years of experience;
interview scheduling for shortlisted candidates; bias audit report; candidate self-service `GET` with a token.
