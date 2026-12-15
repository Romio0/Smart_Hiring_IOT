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

	changesKey := KeyJobChanges(jobID)
	listLen, err := s.rdb.LLen(ctx, changesKey).Result()
	if err != nil {
		return nil, fmt.Errorf("llen changes: %w", err)
	}

	resp := &ChangesResponse{
		JobID:     jobID,
		NextSeq:   afterSeq,
		Truncated: false,
		Changes:   []map[string]any{},
	}
	if listLen == 0 {
		return resp, nil
	}

	oldestRaw, err := s.rdb.LIndex(ctx, changesKey, 0).Result()
	if err != nil {
		return nil, fmt.Errorf("lindex oldest change: %w", err)
	}
	newestRaw, err := s.rdb.LIndex(ctx, changesKey, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("lindex newest change: %w", err)
	}

	oldestSeq, _ := extractSeqAndType(oldestRaw)
	newestSeq, _ := extractSeqAndType(newestRaw)

	if oldestSeq > 1 && afterSeq < oldestSeq-1 {
		resp.Truncated = true
	}
	if afterSeq >= newestSeq {
		return resp, nil
	}

	startIdx := int64(0)
	if afterSeq >= oldestSeq {
		startIdx = afterSeq - oldestSeq
	}

	const batchSize int64 = 500
	for cursor := startIdx; cursor < listLen && len(resp.Changes) < limit; cursor += batchSize {
		end := cursor + batchSize - 1
		if end >= listLen {
			end = listLen - 1
		}
		items, err := s.rdb.LRange(ctx, changesKey, cursor, end).Result()
		if err != nil {
			return nil, fmt.Errorf("lrange changes: %w", err)
		}
		if len(items) == 0 {
			break
		}

		for _, raw := range items {
			var ev map[string]any
			if err := json.Unmarshal([]byte(raw), &ev); err != nil {
				continue
			}
			seq := toInt64(ev["seq"])
			if seq <= afterSeq {
				continue
			}
			resp.NextSeq = seq

			if len(typeFilter) > 0 {
				evType := strings.ToUpper(toString(ev["type"]))
				if _, ok := typeFilter[evType]; !ok {
					continue
				}
			}

			resp.Changes = append(resp.Changes, ev)
			if len(resp.Changes) >= limit {
				break
			}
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
