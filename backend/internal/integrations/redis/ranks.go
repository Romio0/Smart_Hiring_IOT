package redis

import (
	"context"
	"errors"
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

func (s *Store) GetApplicationRanks(ctx context.Context, jobID int64, appIDs []string) (map[string]int64, error) {
	ranks := make(map[string]int64, len(appIDs))
	if len(appIDs) == 0 {
		return ranks, nil
	}

	pipe := s.rdb.Pipeline()
	cmds := make([]*goredis.IntCmd, len(appIDs))
	for i, id := range appIDs {
		cmds[i] = pipe.ZRank(ctx, KeyJobRank(jobID), id)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("zrank pipeline failed: %w", err)
	}

	for i, cmd := range cmds {
		rank, err := cmd.Result()
		if errors.Is(err, goredis.Nil) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("zrank failed: %w", err)
		}
		ranks[appIDs[i]] = rank + 1
	}
	return ranks, nil
}
