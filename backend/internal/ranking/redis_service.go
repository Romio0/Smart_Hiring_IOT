package ranking

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"
)

// ChangeEvent represents a job change event
type ChangeEvent struct {
	Seq              int64  `json:"seq"`
	Type             string `json:"type"`
	TS               string `json:"ts"`
	ApplicationID    string `json:"application_id,omitempty"`
	Score            float64 `json:"score,omitempty"`
	Rank             int    `json:"rank,omitempty"`
	KnockedOut       bool   `json:"knocked_out,omitempty"`
	Top              []TopEntry `json:"top,omitempty"`
	Version          int    `json:"version,omitempty"`
	Rescored         int    `json:"rescored,omitempty"`
	Decision         string `json:"decision,omitempty"`
}

type TopEntry struct {
	Rank            int    `json:"rank"`
	ApplicationID   string `json:"application_id"`
	Name            string `json:"name"`
	Score           float64 `json:"score"`
}

type RankingService struct {
	client *redis.Client
	mu     sync.Mutex
}

func NewRankingService(client *redis.Client) *RankingService {
	return &RankingService{client: client}
}

func (s *RankingService) AddScore(ctx context.Context, jobID int64, appID string, score float64) error {
	key := fmt.Sprintf("job:%d:rank", jobID)
	return s.client.ZAdd(ctx, key, redis.Z{
		Score:  score,
		Member: appID,
	}).Err()
}

func (s *RankingService) GetRanking(ctx context.Context, jobID int64, offset, limit int64) ([]redis.Z, error) {
	key := fmt.Sprintf("job:%d:rank", jobID)
	return s.client.ZRevRangeWithScores(ctx, key, offset, offset+limit-1).Result()
}

func (s *RankingService) EmitChange(ctx context.Context, jobID int64, event ChangeEvent) error {
	key := fmt.Sprintf("job:%d:changes", jobID)
	chKey := fmt.Sprintf("job:%d:pub", jobID)

	if event.Seq == 0 {
		// Use INCR to get a global sequence
		event.Seq, _ = s.client.Incr(ctx, chKey).Result()
	}

	payload, _ := json.Marshal(event)
	_, err := s.client.RPush(ctx, key, payload).Result()
	if err != nil {
		return err
	}

	// Also publish to pubsub for SSE
	return s.client.Publish(ctx, chKey, payload).Err()
}

func (s *RankingService) GetChanges(ctx context.Context, jobID int64, afterSeq int64) ([]ChangeEvent, error) {
	key := fmt.Sprintf("job:%d:changes", jobID)

	// Get all events and filter
	events, err := s.client.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	var result []ChangeEvent
	for _, e := range events {
		var event ChangeEvent
		if err := json.Unmarshal([]byte(e), &event); err == nil {
			if event.Seq > afterSeq {
				result = append(result, event)
			}
		}
	}
	return result, nil
}

// GetChangeSeq gets the latest change sequence for a job
func (s *RankingService) GetChangeSeq(ctx context.Context, jobID int64) int64 {
	chKey := fmt.Sprintf("job:%d:pub", jobID)
	seq, err := s.client.Incr(ctx, chKey).Result()
	if err != nil {
		return 0
	}
	// Decrement back to original value (for checking without incrementing)
	// Actually we want to increment for tracking, so don't decrement
	return seq
}

// GetPubSub returns a pubsub object for the job's channel
func (s *RankingService) GetPubSub(ctx context.Context, jobID int64) *redis.PubSub {
	chKey := fmt.Sprintf("job:%d:pub", jobID)
	return s.client.Subscribe(ctx, chKey)
}