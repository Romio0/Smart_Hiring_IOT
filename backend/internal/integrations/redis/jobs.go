package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

var (
	ErrJobNotFound     = errors.New("job not found")
	ErrAppNotFound     = errors.New("application not found")
	ErrInvalidDecision = errors.New("invalid decision")
)

var validDecisions = map[string]struct{}{
	"NEW":         {},
	"SHORTLISTED": {},
	"REJECTED":    {},
	"HIRED":       {},
}

type JobSyncConfig struct {
	JobID            int64
	Title            string
	Status           string
	Version          int
	RequirementsJSON string
	WeightsJSON      string
	TopN             int
	BlindReview      bool
	ClosesAt         *time.Time
}

type JobCounters struct {
	Status    string
	Version   int
	ChangeSeq int64
	Funnel    FunnelStats
}

var setDecisionScript = goredis.NewScript(`
local appKey     = KEYS[1]
local jobKey     = KEYS[2]
local changesKey = KEYS[3]
local pubKey     = KEYS[4]

local appId       = ARGV[1]
local newDecision = ARGV[2]
local note        = ARGV[3]
local ts          = ARGV[4]
local maxFeedLen  = tonumber(ARGV[5])

if redis.call('EXISTS', appKey) == 0 then
    return {'APP_NOT_FOUND', 0, ''}
end

local oldDecision = redis.call('HGET', appKey, 'decision') or 'NEW'
redis.call('HSET', appKey, 'decision', newDecision, 'decision_note', note)

local function decField(d)
    if d == 'SHORTLISTED' then return 'shortlisted' end
    if d == 'REJECTED' then return 'rejected' end
    if d == 'HIRED' then return 'hired' end
    return nil
end

if oldDecision ~= newDecision then
    local oldField = decField(oldDecision)
    if oldField then
        local cur = tonumber(redis.call('HGET', jobKey, oldField) or '0') or 0
        if cur > 0 then
            redis.call('HINCRBY', jobKey, oldField, -1)
        end
    end
    local newField = decField(newDecision)
    if newField then
        redis.call('HINCRBY', jobKey, newField, 1)
    end
end

local seq = redis.call('HINCRBY', jobKey, 'change_seq', 1)
local evt = string.format(
    '{"seq":%d,"type":"DECISION_CHANGED","application_id":%s,"decision":%s,"ts":%s}',
    seq, cjson.encode(appId), cjson.encode(newDecision), cjson.encode(ts)
)
redis.call('RPUSH', changesKey, evt)
redis.call('LTRIM', changesKey, -maxFeedLen, -1)
redis.call('PUBLISH', pubKey, evt)

return {'OK', seq, evt}
`)

func (s *Store) SyncCreateJob(ctx context.Context, cfg JobSyncConfig) error {
	if cfg.Status == "" {
		cfg.Status = "OPEN"
	}
	if cfg.Version <= 0 {
		cfg.Version = 1
	}
	if cfg.TopN <= 0 {
		cfg.TopN = 10
	}

	blind := "0"
	if cfg.BlindReview {
		blind = "1"
	}
	closesAtStr := ""
	closesAtMs := int64(0)
	if cfg.ClosesAt != nil && !cfg.ClosesAt.IsZero() {
		closesAtStr = cfg.ClosesAt.UTC().Format(time.RFC3339)
		closesAtMs = cfg.ClosesAt.UTC().UnixMilli()
	}

	jobIDStr := strconv.FormatInt(cfg.JobID, 10)
	pipe := s.rdb.TxPipeline()
	pipe.HSet(ctx, KeyJob(cfg.JobID), map[string]any{
		"title":        cfg.Title,
		"status":       strings.ToUpper(cfg.Status),
		"version":      cfg.Version,
		"requirements": cfg.RequirementsJSON,
		"weights":      cfg.WeightsJSON,
		"top_n":        cfg.TopN,
		"blind_review": blind,
		"closes_at":    closesAtStr,
		"closes_at_ms": closesAtMs,
		"change_seq":   0,
		"received":     0,
		"scored":       0,
		"failed":       0,
		"knocked_out":  0,
		"queued":       0,
		"shortlisted":  0,
		"rejected":     0,
		"hired":        0,
		"score_sum":    0,
	})
	pipe.SAdd(ctx, KeyJobsIDs, jobIDStr)
	if strings.EqualFold(cfg.Status, "OPEN") {
		pipe.SAdd(ctx, KeyJobsOpen, jobIDStr)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("sync create job: %w", err)
	}
	return nil
}
func (s *Store) SyncUpdateJob(ctx context.Context, cfg JobSyncConfig, emitJobUpdated bool) error {
	exists, err := s.rdb.SIsMember(ctx, KeyJobsIDs, strconv.FormatInt(cfg.JobID, 10)).Result()
	if err != nil {
		return fmt.Errorf("check job existence: %w", err)
	}
	if !exists {
		return ErrJobNotFound
	}

	fields := map[string]any{}
	if cfg.Title != "" {
		fields["title"] = cfg.Title
	}
	if cfg.Version > 0 {
		fields["version"] = cfg.Version
	}
	if cfg.RequirementsJSON != "" {
		fields["requirements"] = cfg.RequirementsJSON
	}
	if cfg.WeightsJSON != "" {
		fields["weights"] = cfg.WeightsJSON
	}
	if cfg.TopN > 0 {
		fields["top_n"] = cfg.TopN
	}
	if cfg.BlindReview {
		fields["blind_review"] = "1"
	} else {
		fields["blind_review"] = "0"
	}
	if cfg.ClosesAt != nil && !cfg.ClosesAt.IsZero() {
		fields["closes_at"] = cfg.ClosesAt.UTC().Format(time.RFC3339)
		fields["closes_at_ms"] = cfg.ClosesAt.UTC().UnixMilli()
	}

	if len(fields) > 0 {
		if err := s.rdb.HSet(ctx, KeyJob(cfg.JobID), fields).Err(); err != nil {
			return fmt.Errorf("sync update job: %w", err)
		}
	}

	if emitJobUpdated {
		if _, _, err := s.appendAndPublishEvent(ctx, cfg.JobID, "JOB_UPDATED", map[string]any{
			"version": cfg.Version,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) CloseJob(ctx context.Context, jobID int64) error {
	jobIDStr := strconv.FormatInt(jobID, 10)
	exists, err := s.rdb.SIsMember(ctx, KeyJobsIDs, jobIDStr).Result()
	if err != nil {
		return fmt.Errorf("check job existence: %w", err)
	}
	if !exists {
		return ErrJobNotFound
	}

	curStatus, err := s.rdb.HGet(ctx, KeyJob(jobID), "status").Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return fmt.Errorf("read job status: %w", err)
	}
	if strings.EqualFold(curStatus, "CLOSED") {
		return nil
	}

	pipe := s.rdb.TxPipeline()
	pipe.HSet(ctx, KeyJob(jobID), "status", "CLOSED")
	pipe.SRem(ctx, KeyJobsOpen, jobIDStr)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("close job update: %w", err)
	}

	if _, _, err := s.appendAndPublishEvent(ctx, jobID, "JOB_CLOSED", nil); err != nil {
		return err
	}

	ttlPipe := s.rdb.Pipeline()
	for _, k := range JobOwnedKeys(jobID) {
		ttlPipe.Expire(ctx, k, ClosedJobTTL)
	}
	appIDs, _ := s.collectJobAppIDs(ctx, jobID)
	for _, id := range appIDs {
		ttlPipe.Expire(ctx, KeyApp(id), ClosedJobTTL)
	}
	_, _ = ttlPipe.Exec(ctx)
	return nil
}
func (s *Store) DeleteJob(ctx context.Context, jobID int64) (int64, error) {
	jobIDStr := strconv.FormatInt(jobID, 10)
	exists, err := s.rdb.SIsMember(ctx, KeyJobsIDs, jobIDStr).Result()
	if err != nil {
		return 0, fmt.Errorf("check job existence: %w", err)
	}
	if !exists {
		return 0, ErrJobNotFound
	}

	appIDs, err := s.collectJobAppIDs(ctx, jobID)
	if err != nil {
		return 0, err
	}

	const chunkSize = 500
	for i := 0; i < len(appIDs); i += chunkSize {
		end := i + chunkSize
		if end > len(appIDs) {
			end = len(appIDs)
		}
		delKeys := make([]string, 0, end-i)
		for _, id := range appIDs[i:end] {
			delKeys = append(delKeys, KeyApp(id))
		}
		if err := s.rdb.Unlink(ctx, delKeys...).Err(); err != nil {
			return 0, fmt.Errorf("delete app keys: %w", err)
		}
	}

	pipe := s.rdb.TxPipeline()
	pipe.Unlink(ctx, JobOwnedKeys(jobID)...)
	pipe.SRem(ctx, KeyJobsIDs, jobIDStr)
	pipe.SRem(ctx, KeyJobsOpen, jobIDStr)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, fmt.Errorf("delete job keys: %w", err)
	}

	return int64(len(appIDs)), nil
}

func (s *Store) SetDecision(ctx context.Context, appID, decision, note string) (string, error) {
	dec := strings.ToUpper(strings.TrimSpace(decision))
	if _, ok := validDecisions[dec]; !ok {
		return "", ErrInvalidDecision
	}

	jobIDStr, err := s.rdb.HGet(ctx, KeyApp(appID), "job_id").Result()
	if errors.Is(err, goredis.Nil) {
		return "", ErrAppNotFound
	}
	if err != nil {
		return "", fmt.Errorf("lookup application job_id: %w", err)
	}
	jobID, err := strconv.ParseInt(jobIDStr, 10, 64)
	if err != nil {
		return "", fmt.Errorf("invalid job_id in app hash: %w", err)
	}

	keys := []string{
		KeyApp(appID),
		KeyJob(jobID),
		KeyJobChanges(jobID),
		KeyJobPub(jobID),
	}
	args := []any{
		appID,
		dec,
		note,
		time.Now().UTC().Format(time.RFC3339),
		strconv.Itoa(MaxChangeFeedLen),
	}

	raw, err := setDecisionScript.Run(ctx, s.rdb, keys, args...).Slice()
	if err != nil {
		return "", fmt.Errorf("set decision lua failed: %w", err)
	}
	if len(raw) == 0 || toString(raw[0]) == "APP_NOT_FOUND" {
		return "", ErrAppNotFound
	}
	return dec, nil
}

func (s *Store) EmitRescoreCompleted(ctx context.Context, jobID int64, version int, rescored int64) (int64, error) {
	seq, _, err := s.appendAndPublishEvent(ctx, jobID, "RESCORE_COMPLETED", map[string]any{
		"version":  version,
		"rescored": rescored,
	})
	return seq, err
}
func (s *Store) GetApplicationRank(ctx context.Context, jobID int64, appID string) (*int64, error) {
	r, err := s.rdb.ZRank(ctx, KeyJobRank(jobID), appID).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("zrank failed: %w", err)
	}
	rank := r + 1
	return &rank, nil
}
func (s *Store) GetJobCounters(ctx context.Context, jobID int64) (*JobCounters, error) {
	m, err := s.rdb.HGetAll(ctx, KeyJob(jobID)).Result()
	if err != nil {
		return nil, fmt.Errorf("hgetall job: %w", err)
	}
	if len(m) == 0 {
		return nil, ErrJobNotFound
	}
	return &JobCounters{
		Status:    m["status"],
		Version:   int(toInt64(m["version"])),
		ChangeSeq: toInt64(m["change_seq"]),
		Funnel: FunnelStats{
			Received:    int(toInt64(m["received"])),
			Queued:      int(toInt64(m["queued"])),
			Scored:      int(toInt64(m["scored"])),
			Failed:      int(toInt64(m["failed"])),
			KnockedOut:  int(toInt64(m["knocked_out"])),
			Shortlisted: int(toInt64(m["shortlisted"])),
			Rejected:    int(toInt64(m["rejected"])),
			Hired:       int(toInt64(m["hired"])),
		},
	}, nil
}

func (s *Store) collectJobAppIDs(ctx context.Context, jobID int64) ([]string, error) {
	seen := make(map[string]struct{})
	if vals, err := s.rdb.HVals(ctx, KeyJobEmails(jobID)).Result(); err == nil {
		for _, id := range vals {
			seen[id] = struct{}{}
		}
	}
	if vals, err := s.rdb.ZRange(ctx, KeyJobRank(jobID), 0, -1).Result(); err == nil {
		for _, id := range vals {
			seen[id] = struct{}{}
		}
	}
	if vals, err := s.rdb.ZRange(ctx, KeyJobKnockedOut(jobID), 0, -1).Result(); err == nil {
		for _, id := range vals {
			seen[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	return out, nil
}
