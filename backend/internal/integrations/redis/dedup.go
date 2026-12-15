package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type ReserveStatus string

const (
	ReserveAccepted       ReserveStatus = "ACCEPTED"
	ReserveReplay         ReserveStatus = "REPLAY"
	ReserveDuplicateEmail ReserveStatus = "DUPLICATE_EMAIL"
	ReserveJobNotFound    ReserveStatus = "JOB_NOT_FOUND"
	ReserveJobClosed      ReserveStatus = "JOB_CLOSED"
	ReserveAppIDConflict  ReserveStatus = "APP_ID_CONFLICT"
)

type QueuedApplicationInput struct {
	JobID         int64
	ApplicationID string
	Name          string
	Email         string
	Phone         string
	Location      string
	AppliedAt     time.Time
}

// KEYS[1]: jobs:ids
// KEYS[2]: jobs:open
// KEYS[3]: job:{id}
// KEYS[4]: job:{id}:emails
// KEYS[5]: app:{application_id}
//
// ARGV[1]: job_id
// ARGV[2]: application_id
// ARGV[3]: lower_email
// ARGV[4]: candidate_name
// ARGV[5]: candidate_phone
// ARGV[6]: candidate_location
// ARGV[7]: applied_at (RFC3339 UTC)
// ARGV[8]: now_ms (Unix ms for closes_at_ms check)
var reserveAndQueueScript = goredis.NewScript(`
local jobsIdsKey  = KEYS[1]
local jobsOpenKey = KEYS[2]
local jobKey      = KEYS[3]
local emailsKey   = KEYS[4]
local appKey      = KEYS[5]

local jobId    = ARGV[1]
local appId    = ARGV[2]
local email    = ARGV[3]
local name     = ARGV[4]
local phone    = ARGV[5]
local location = ARGV[6]
local applied  = ARGV[7]
local nowMs    = tonumber(ARGV[8])

if redis.call('SISMEMBER', jobsIdsKey, jobId) == 0 then
    return 'JOB_NOT_FOUND'
end

-- Rule 1: idempotent replay of the exact same application_id
if redis.call('EXISTS', appKey) == 1 then
    if redis.call('HGET', appKey, 'job_id') == jobId then
        return 'REPLAY'
    end
    -- same application_id already used by a different job: never overwrite it
    return 'APP_ID_CONFLICT'
end

-- Check OPEN status and closes_at_ms
if redis.call('SISMEMBER', jobsOpenKey, jobId) == 0 then
    return 'JOB_CLOSED'
end
local closesAtMs = tonumber(redis.call('HGET', jobKey, 'closes_at_ms') or '0')
if closesAtMs > 0 and nowMs >= closesAtMs then
    return 'JOB_CLOSED'
end

-- Rule 2: atomic one application per email per job via HSETNX
local reserved = redis.call('HSETNX', emailsKey, email, appId)
if reserved == 0 then
    local existingAppId = redis.call('HGET', emailsKey, email)
    if existingAppId == appId then
        return 'REPLAY'
    end
    return 'DUPLICATE_EMAIL'
end

-- Rule 8: immediately readable QUEUED stub before API replies 202
redis.call('HSET', appKey,
    'job_id', jobId,
    'name', name,
    'email', email,
    'phone', phone,
    'location', location,
    'processing_status', 'QUEUED',
    'decision', 'NEW',
    'knocked_out', '0',
    'scored_version', '0',
    'applied_at', applied
)

redis.call('HINCRBY', jobKey, 'received', 1)
redis.call('HINCRBY', jobKey, 'queued', 1)

return 'ACCEPTED'
`)

var markFailedScript = goredis.NewScript(`
local jobKey = KEYS[1]
local appKey = KEYS[2]

if redis.call('EXISTS', appKey) == 0 then
    return 0
end

local status = redis.call('HGET', appKey, 'processing_status')
if status == 'FAILED' or status == 'SCORED' then
    return 0
end

redis.call('HSET', appKey, 'processing_status', 'FAILED')
redis.call('HINCRBY', jobKey, 'failed', 1)

local q = tonumber(redis.call('HGET', jobKey, 'queued') or '0')
if q > 0 then
    redis.call('HINCRBY', jobKey, 'queued', -1)
end

return 1
`)

var rollbackQueuedScript = goredis.NewScript(`
local jobKey    = KEYS[1]
local emailsKey = KEYS[2]
local appKey    = KEYS[3]

local appId = ARGV[1]
local email = ARGV[2]

if redis.call('HGET', appKey, 'processing_status') ~= 'QUEUED' then
    return 0
end

if redis.call('HGET', emailsKey, email) == appId then
    redis.call('HDEL', emailsKey, email)
end

redis.call('DEL', appKey)

local r = tonumber(redis.call('HGET', jobKey, 'received') or '0')
if r > 0 then
    redis.call('HINCRBY', jobKey, 'received', -1)
end
local q = tonumber(redis.call('HGET', jobKey, 'queued') or '0')
if q > 0 then
    redis.call('HINCRBY', jobKey, 'queued', -1)
end

return 1
`)

func (s *Store) ReserveAndQueueApplication(ctx context.Context, in QueuedApplicationInput) (ReserveStatus, error) {
	appID := strings.TrimSpace(in.ApplicationID)
	email := strings.ToLower(strings.TrimSpace(in.Email))
	if appID == "" || email == "" {
		return "", fmt.Errorf("application_id and email are required")
	}

	appliedAt := in.AppliedAt.UTC()
	if appliedAt.IsZero() {
		appliedAt = time.Now().UTC()
	}

	keys := []string{
		KeyJobsIDs,
		KeyJobsOpen,
		KeyJob(in.JobID),
		KeyJobEmails(in.JobID),
		KeyApp(appID),
	}
	args := []any{
		strconv.FormatInt(in.JobID, 10),
		appID,
		email,
		strings.TrimSpace(in.Name),
		strings.TrimSpace(in.Phone),
		strings.TrimSpace(in.Location),
		appliedAt.Format(time.RFC3339),
		time.Now().UTC().UnixMilli(),
	}

	res, err := reserveAndQueueScript.Run(ctx, s.rdb, keys, args...).Text()
	if err != nil {
		return "", fmt.Errorf("reserve and queue script failed: %w", err)
	}

	return ReserveStatus(res), nil
}

func (s *Store) MarkApplicationFailed(ctx context.Context, jobID int64, appID string) (bool, error) {
	keys := []string{KeyJob(jobID), KeyApp(appID)}
	n, err := markFailedScript.Run(ctx, s.rdb, keys).Int()
	if err != nil {
		return false, fmt.Errorf("mark application failed: %w", err)
	}
	return n == 1, nil
}

func (s *Store) RollbackQueuedApplication(ctx context.Context, jobID int64, appID, email string) error {
	keys := []string{
		KeyJob(jobID),
		KeyJobEmails(jobID),
		KeyApp(appID),
	}
	_, err := rollbackQueuedScript.Run(ctx, s.rdb, keys, appID, strings.ToLower(strings.TrimSpace(email))).Result()
	if err != nil {
		return fmt.Errorf("rollback queued application failed: %w", err)
	}
	return nil
}

func (s *Store) GetApplicationHash(ctx context.Context, appID string) (map[string]string, error) {
	m, err := s.rdb.HGetAll(ctx, KeyApp(appID)).Result()
	if err != nil {
		return nil, fmt.Errorf("get application hash failed: %w", err)
	}
	return m, nil
}
