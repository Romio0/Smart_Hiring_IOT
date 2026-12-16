package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// KEYS[1]:  job:{id}
// KEYS[2]:  job:{id}:rank
// KEYS[3]:  job:{id}:knocked_out
// KEYS[4]:  job:{id}:hist
// KEYS[5]:  job:{id}:skills
// KEYS[6]:  job:{id}:changes
// KEYS[7]:  job:{id}:top
// KEYS[8]:  job:{id}:pub
// KEYS[9]:  app:{application_id}
// KEYS[10]: job:{id}:rate:scored:{unix_sec}
// ARGV[16]: TTL (seconds) applied to keys of a CLOSED job that have none
var applyScoreScript = goredis.NewScript(`
local jobKey     = KEYS[1]
local rankKey    = KEYS[2]
local koKey      = KEYS[3]
local histKey    = KEYS[4]
local skillsKey  = KEYS[5]
local changesKey = KEYS[6]
local topKey     = KEYS[7]
local pubKey     = KEYS[8]
local appKey     = KEYS[9]
local rateKey    = KEYS[10]

local jobId         = ARGV[1]
local appId         = ARGV[2]
local name          = ARGV[3]
local email         = ARGV[4]
local scoreStr      = ARGV[5]
local compositeStr  = ARGV[6]
local newBucket     = ARGV[7]
local breakdownJson = ARGV[8]
local matchedJson   = ARGV[9]
local missingJson   = ARGV[10]
local knockedOut    = tonumber(ARGV[11])
local jobVersion    = tonumber(ARGV[12])
local appliedAt     = ARGV[13]
local scoredAt      = ARGV[14]
local maxFeedLen    = tonumber(ARGV[15])
local closedTtl      = tonumber(ARGV[16])

if redis.call('EXISTS', jobKey) == 0 then
    return {'JOB_NOT_FOUND', -1, '', '', 0}
end

-- An application id belongs to exactly one job: never touch another job's data
local ownerJob = redis.call('HGET', appKey, 'job_id')
if ownerJob and ownerJob ~= '' and ownerJob ~= jobId then
    return {'JOB_MISMATCH', -1, '', '', 0}
end

local prevStatus  = redis.call('HGET', appKey, 'processing_status') or ''
local prevVer     = tonumber(redis.call('HGET', appKey, 'scored_version') or '0') or 0
local prevScore   = tonumber(redis.call('HGET', appKey, 'score') or '0') or 0
local prevBucket  = redis.call('HGET', appKey, 'score_bucket') or ''
local prevKo      = tonumber(redis.call('HGET', appKey, 'knocked_out') or '0') or 0
local prevMatched = redis.call('HGET', appKey, 'matched') or ''

-- Rule 3: never allow an older job version to overwrite a newer score
if prevStatus == 'SCORED' and jobVersion < prevVer then
    return {'STALE_VERSION', -1, '', '', 0}
end

local scoreNum     = tonumber(scoreStr)
local compositeNum = tonumber(compositeStr)

-- Preserve candidate fields if worker omitted them
if name == '' then
    name = redis.call('HGET', appKey, 'name') or ''
end
if email == '' then
    email = redis.call('HGET', appKey, 'email') or ''
end
if appliedAt == '' then
    appliedAt = redis.call('HGET', appKey, 'applied_at') or scoredAt
end
local decision = redis.call('HGET', appKey, 'decision')
if not decision or decision == '' then
    decision = 'NEW'
end

-- Update job counters & score_sum without double-counting on rescore
if prevStatus == 'SCORED' then
    local delta = scoreNum - prevScore
    if delta ~= 0 then
        redis.call('HINCRBYFLOAT', jobKey, 'score_sum', delta)
    end
    if prevBucket ~= '' and prevBucket ~= newBucket then
        local curB = tonumber(redis.call('HGET', histKey, prevBucket) or '0') or 0
        if curB > 0 then
            redis.call('HINCRBY', histKey, prevBucket, -1)
        end
        redis.call('HINCRBY', histKey, newBucket, 1)
    elseif prevBucket == '' then
        redis.call('HINCRBY', histKey, newBucket, 1)
    end
    if prevKo == 0 and knockedOut == 1 then
        redis.call('HINCRBY', jobKey, 'knocked_out', 1)
    elseif prevKo == 1 and knockedOut == 0 then
        local curKo = tonumber(redis.call('HGET', jobKey, 'knocked_out') or '0') or 0
        if curKo > 0 then
            redis.call('HINCRBY', jobKey, 'knocked_out', -1)
        end
    end
else
    if prevStatus == 'QUEUED' then
        local q = tonumber(redis.call('HGET', jobKey, 'queued') or '0') or 0
        if q > 0 then
            redis.call('HINCRBY', jobKey, 'queued', -1)
        end
    elseif prevStatus == 'FAILED' then
        local f = tonumber(redis.call('HGET', jobKey, 'failed') or '0') or 0
        if f > 0 then
            redis.call('HINCRBY', jobKey, 'failed', -1)
        end
    else
        redis.call('HINCRBY', jobKey, 'received', 1)
    end
    redis.call('HINCRBY', jobKey, 'scored', 1)
    redis.call('HINCRBYFLOAT', jobKey, 'score_sum', scoreNum)
    redis.call('HINCRBY', histKey, newBucket, 1)
    if knockedOut == 1 then
        redis.call('HINCRBY', jobKey, 'knocked_out', 1)
    end
end

-- Adjust skill coverage counts cleanly (decrement previous skills on rescore)
if prevStatus == 'SCORED' and prevMatched ~= '' then
    local okPrev, oldArr = pcall(cjson.decode, prevMatched)
    if okPrev and type(oldArr) == 'table' then
        for _, sk in ipairs(oldArr) do
            local cur = tonumber(redis.call('HGET', skillsKey, sk) or '0') or 0
            if cur > 1 then
                redis.call('HINCRBY', skillsKey, sk, -1)
            else
                redis.call('HDEL', skillsKey, sk)
            end
        end
    end
end
local okNew, newArr = pcall(cjson.decode, matchedJson)
if okNew and type(newArr) == 'table' then
    for _, sk in ipairs(newArr) do
        redis.call('HINCRBY', skillsKey, sk, 1)
    end
end

-- Persist application state in app:{application_id}
redis.call('HSET', appKey,
    'job_id', jobId,
    'name', name,
    'email', email,
    'score', scoreStr,
    'score_bucket', newBucket,
    'breakdown', breakdownJson,
    'matched', matchedJson,
    'missing', missingJson,
    'knocked_out', tostring(knockedOut),
    'decision', decision,
    'processing_status', 'SCORED',
    'scored_version', tostring(jobVersion),
    'applied_at', appliedAt,
    'scored_at', scoredAt
)

-- Update ranking sorted sets
local rank = -1
if knockedOut == 1 then
    redis.call('ZREM', rankKey, appId)
    redis.call('ZADD', koKey, compositeNum, appId)
else
    redis.call('ZREM', koKey, appId)
    redis.call('ZADD', rankKey, compositeNum, appId)
    local r = redis.call('ZRANK', rankKey, appId)
    if r then
        rank = r + 1
    end
end

-- Track per-second scoring throughput
redis.call('INCR', rateKey)
redis.call('EXPIRE', rateKey, 15)

-- Emit APPLICATION_SCORED (never coalesced)
local seq1 = redis.call('HINCRBY', jobKey, 'change_seq', 1)
local rankJson = (rank > 0) and tostring(rank) or 'null'
local koJson   = (knockedOut == 1) and 'true' or 'false'
local scoredEvt = string.format(
    '{"seq":%d,"type":"APPLICATION_SCORED","application_id":%s,"score":%s,"rank":%s,"knocked_out":%s,"ts":%s}',
    seq1, cjson.encode(appId), scoreStr, rankJson, koJson, cjson.encode(scoredAt)
)
redis.call('RPUSH', changesKey, scoredEvt)
redis.call('LTRIM', changesKey, -maxFeedLen, -1)
redis.call('PUBLISH', pubKey, scoredEvt)

-- Compute current top-N deterministically and emit TOP_CHANGED only when changed
local topN     = tonumber(redis.call('HGET', jobKey, 'top_n') or '10') or 10
local blindVal = redis.call('HGET', jobKey, 'blind_review') or '0'
local isBlind  = (blindVal == '1' or blindVal == 'true')

local topIds   = redis.call('ZRANGE', rankKey, 0, topN - 1)
local topItems = {}
for i, id in ipairs(topIds) do
    local candName
    if isBlind then
        candName = 'Candidate ' .. id
    else
        candName = redis.call('HGET', 'app:' .. id, 'name') or ''
    end
    local candScore = redis.call('HGET', 'app:' .. id, 'score') or '0'
    topItems[i] = string.format(
        '{"rank":%d,"application_id":%s,"name":%s,"score":%s}',
        i, cjson.encode(id), cjson.encode(candName), candScore
    )
end

local newTopJson = '[' .. table.concat(topItems, ',') .. ']'
local oldTopJson = redis.call('GET', topKey) or ''

local topEvt = ''
local topSeq = 0
if newTopJson ~= oldTopJson then
    redis.call('SET', topKey, newTopJson)
    topSeq = redis.call('HINCRBY', jobKey, 'change_seq', 1)
    topEvt = string.format(
        '{"seq":%d,"type":"TOP_CHANGED","top":%s,"ts":%s}',
        topSeq, newTopJson, cjson.encode(scoredAt)
    )
    redis.call('RPUSH', changesKey, topEvt)
    redis.call('LTRIM', changesKey, -maxFeedLen, -1)
    redis.call('PUBLISH', pubKey, topEvt)
end

-- A closed job's keys carry a TTL (see CloseJob). Keys created by this script
-- after the close (e.g. a new skills hash) must not outlive it: give every
-- touched key that has no TTL the same one.
if redis.call('HGET', jobKey, 'status') == 'CLOSED' and closedTtl > 0 then
    for _, k in ipairs({jobKey, rankKey, koKey, histKey, skillsKey, changesKey, topKey, appKey}) do
        if redis.call('TTL', k) == -1 then
            redis.call('EXPIRE', k, closedTtl)
        end
    end
end

return {'APPLIED', rank, scoredEvt, topEvt, topSeq}
`)

func (s *Store) ApplyScoreAtomic(ctx context.Context, in ScoreUpdate) (*ScoreApplyResult, error) {
	appID := strings.TrimSpace(in.ApplicationID)
	if appID == "" {
		return nil, fmt.Errorf("application_id is required")
	}
	if math.IsNaN(in.Score) || math.IsInf(in.Score, 0) {
		return nil, ErrInvalidScore
	}

	score := math.Round(in.Score*100) / 100
	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	scoreStr := strconv.FormatFloat(score, 'f', -1, 64)

	scoredAt := in.ScoredAt.UTC()
	if scoredAt.IsZero() {
		scoredAt = time.Now().UTC()
	}
	appliedAt := in.AppliedAt.UTC()
	if appliedAt.IsZero() {

		appliedAt = scoredAt
		if stored, err := s.rdb.HGet(ctx, KeyApp(appID), "applied_at").Result(); err == nil {
			if t, perr := time.Parse(time.RFC3339, stored); perr == nil {
				appliedAt = t.UTC()
			}
		}
	}

	comp := CompositeScore(score, appliedAt)
	compStr := strconv.FormatFloat(comp, 'f', 0, 64)

	breakdownBytes, err := json.Marshal(in.Breakdown)
	if err != nil {
		return nil, fmt.Errorf("marshal breakdown: %w", err)
	}
	matchedNorm := dedupNormalizedSkills(in.MatchedSkills)
	missingNorm := dedupNormalizedSkills(in.MissingSkills)
	matchedBytes, _ := json.Marshal(matchedNorm)
	missingBytes, _ := json.Marshal(missingNorm)

	koFlag := "0"
	if in.KnockedOut {
		koFlag = "1"
	}

	keys := []string{
		KeyJob(in.JobID),
		KeyJobRank(in.JobID),
		KeyJobKnockedOut(in.JobID),
		KeyJobHist(in.JobID),
		KeyJobSkills(in.JobID),
		KeyJobChanges(in.JobID),
		KeyJobTop(in.JobID),
		KeyJobPub(in.JobID),
		KeyApp(appID),
		fmt.Sprintf("job:%d:rate:scored:%d", in.JobID, scoredAt.Unix()),
	}

	args := []any{
		strconv.FormatInt(in.JobID, 10),
		appID,
		strings.TrimSpace(in.Name),
		strings.ToLower(strings.TrimSpace(in.Email)),
		scoreStr,
		compStr,
		ScoreBucket(score),
		string(breakdownBytes),
		string(matchedBytes),
		string(missingBytes),
		koFlag,
		strconv.Itoa(in.JobVersion),
		appliedAt.Format(time.RFC3339),
		scoredAt.Format(time.RFC3339),
		strconv.Itoa(MaxChangeFeedLen),
		strconv.FormatInt(int64(ClosedJobTTL/time.Second), 10),
	}

	raw, err := applyScoreScript.Run(ctx, s.rdb, keys, args...).Slice()
	if err != nil {
		return nil, fmt.Errorf("apply score lua failed: %w", err)
	}
	if len(raw) < 5 {
		return nil, fmt.Errorf("unexpected lua result length: %d", len(raw))
	}

	reason := toString(raw[0])
	switch reason {
	case "JOB_NOT_FOUND":
		return nil, ErrJobNotFound
	case "JOB_MISMATCH":
		return nil, ErrAppJobMismatch
	}

	res := &ScoreApplyResult{
		Applied:         reason == "APPLIED",
		Reason:          reason,
		ScoredEventJSON: toString(raw[2]),
		TopChangedJSON:  toString(raw[3]),
		TopChangedSeq:   toInt64(raw[4]),
	}
	if r := toInt64(raw[1]); r > 0 {
		res.Rank = &r
	}
	return res, nil
}

func dedupNormalizedSkills(skills []string) []string {
	if len(skills) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(skills))
	out := make([]string, 0, len(skills))
	for _, raw := range skills {
		norm := NormalizeSkill(raw)
		if norm == "" {
			continue
		}
		if _, exists := seen[norm]; !exists {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	return out
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		if x == nil {
			return ""
		}
		return fmt.Sprint(x)
	}
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
