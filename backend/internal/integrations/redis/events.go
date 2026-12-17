package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

var appendEventScript = goredis.NewScript(`
local jobKey     = KEYS[1]
local changesKey = KEYS[2]
local pubKey     = KEYS[3]

local eventType   = ARGV[1]
local payloadJson = ARGV[2]
local ts          = ARGV[3]
local maxFeedLen  = tonumber(ARGV[4])

if redis.call('EXISTS', jobKey) == 0 then
    return {0, ''}
end

local seq = redis.call('HINCRBY', jobKey, 'change_seq', 1)
local obj = cjson.decode(payloadJson)
obj['seq']  = seq
obj['type'] = eventType
obj['ts']   = ts

local encoded = cjson.encode(obj)
redis.call('RPUSH', changesKey, encoded)
redis.call('LTRIM', changesKey, -maxFeedLen, -1)
redis.call('PUBLISH', pubKey, encoded)

return {seq, encoded}
`)

func (s *Store) appendAndPublishEvent(ctx context.Context, jobID int64, eventType string, extra map[string]any) (int64, string, error) {
	if extra == nil {
		extra = map[string]any{}
	}
	payloadBytes, err := json.Marshal(extra)
	if err != nil {
		return 0, "", fmt.Errorf("marshal event payload: %w", err)
	}

	keys := []string{
		KeyJob(jobID),
		KeyJobChanges(jobID),
		KeyJobPub(jobID),
	}
	args := []any{
		eventType,
		string(payloadBytes),
		time.Now().UTC().Format(time.RFC3339),
		strconv.Itoa(MaxChangeFeedLen),
	}

	raw, err := appendEventScript.Run(ctx, s.rdb, keys, args...).Slice()
	if err != nil {
		return 0, "", fmt.Errorf("append event lua failed: %w", err)
	}
	if len(raw) < 2 {
		return 0, "", fmt.Errorf("unexpected append event result")
	}

	seq := toInt64(raw[0])
	if seq == 0 {
		return 0, "", ErrJobNotFound
	}
	return seq, toString(raw[1]), nil
}

var readChangesScript = goredis.NewScript(`
local key      = KEYS[1]
local afterSeq = tonumber(ARGV[1])
local maxItems = tonumber(ARGV[2])

local len = redis.call('LLEN', key)
if len == 0 then
    return {0, 0}
end

local oldest = cjson.decode(redis.call('LINDEX', key, 0)).seq
local newest = cjson.decode(redis.call('LINDEX', key, -1)).seq

local res = {oldest, newest}
if afterSeq >= newest then
    return res
end

-- seqs in the feed are contiguous, so the index of the next event is direct
local startIdx = 0
if afterSeq >= oldest then
    startIdx = afterSeq - oldest + 1
end

local items = redis.call('LRANGE', key, startIdx, startIdx + maxItems - 1)
for i = 1, #items do
    res[#res + 1] = items[i]
end
return res
`)

func (s *Store) GetChanges(ctx context.Context, jobID int64, afterSeq int64, limit int, types []string) (*ChangesResponse, error) {
	exists, err := s.rdb.SIsMember(ctx, KeyJobsIDs, strconv.FormatInt(jobID, 10)).Result()
	if err != nil {
		return nil, fmt.Errorf("check job existence: %w", err)
	}
	if !exists {
		return nil, ErrJobNotFound
	}

	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	if afterSeq < 0 {
		afterSeq = 0
	}

	typeFilter := make(map[string]struct{}, len(types))
	for _, t := range types {
		t = strings.ToUpper(strings.TrimSpace(t))
		if t != "" {
			typeFilter[t] = struct{}{}
		}
	}

	resp := &ChangesResponse{
		JobID:     jobID,
		NextSeq:   afterSeq,
		Truncated: false,
		Changes:   []map[string]any{},
	}

	const batchSize = 500
	cursor := afterSeq
	first := true
	for len(resp.Changes) < limit {
		raw, err := readChangesScript.Run(ctx, s.rdb, []string{KeyJobChanges(jobID)}, cursor, batchSize).Slice()
		if err != nil {
			return nil, fmt.Errorf("read changes lua failed: %w", err)
		}
		if len(raw) < 2 {
			return nil, fmt.Errorf("unexpected read changes result")
		}
		oldestSeq, newestSeq := toInt64(raw[0]), toInt64(raw[1])
		if first {
			first = false
			if oldestSeq > 1 && afterSeq < oldestSeq-1 {
				resp.Truncated = true
			}
		}
		items := raw[2:]
		if len(items) == 0 {
			break
		}

		for _, it := range items {
			var ev map[string]any
			if err := json.Unmarshal([]byte(toString(it)), &ev); err != nil {
				continue
			}
			seq := toInt64(ev["seq"])
			if seq <= cursor {
				continue
			}
			cursor = seq
			resp.NextSeq = seq

			if len(typeFilter) > 0 {
				if _, ok := typeFilter[strings.ToUpper(toString(ev["type"]))]; !ok {
					continue
				}
			}
			resp.Changes = append(resp.Changes, ev)
			if len(resp.Changes) >= limit {
				break
			}
		}

		if cursor >= newestSeq || len(items) < batchSize {
			break
		}
	}

	return resp, nil
}

func (s *Store) SubscribeChanges(ctx context.Context, jobID int64) *goredis.PubSub {
	return s.rdb.Subscribe(ctx, KeyJobPub(jobID))
}

func extractSeqAndType(raw string) (int64, string) {
	var head struct {
		Seq  int64  `json:"seq"`
		Type string `json:"type"`
	}
	_ = json.Unmarshal([]byte(raw), &head)
	return head.Seq, head.Type
}
