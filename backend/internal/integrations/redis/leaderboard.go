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

func (s *Store) GetLeaderboard(ctx context.Context, jobID int64, q LeaderboardQuery) (*LeaderboardResponse, error) {
	jobMeta, err := s.rdb.HGetAll(ctx, KeyJob(jobID)).Result()
	if err != nil {
		return nil, fmt.Errorf("read job metadata: %w", err)
	}
	if len(jobMeta) == 0 {
		return nil, ErrJobNotFound
	}

	if q.Limit <= 0 {
		q.Limit = 20
	}
	if q.Limit > 500 {
		q.Limit = 500
	}
	if q.Offset < 0 {
		q.Offset = 0
	}
	if q.MinScore < 0 {
		q.MinScore = 0
	}
	if q.MinScore > 100 {
		q.MinScore = 100
	}

	decisionFilter := strings.ToUpper(strings.TrimSpace(q.Decision))
	if decisionFilter == "" || decisionFilter == "ALL" {
		decisionFilter = ""
	}
	reqSkills := dedupNormalizedSkills(q.Skills)
	blind := jobMeta["blind_review"] == "1" || strings.EqualFold(jobMeta["blind_review"], "true")

	totalRanked, err := s.rdb.ZCard(ctx, KeyJobRank(jobID)).Result()
	if err != nil {
		return nil, fmt.Errorf("zcard rank: %w", err)
	}

	resp := &LeaderboardResponse{
		JobID:         jobID,
		JobVersion:    int(toInt64(jobMeta["version"])),
		ChangeSeq:     toInt64(jobMeta["change_seq"]),
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		TotalReceived: toInt64(jobMeta["received"]),
		TotalScored:   toInt64(jobMeta["scored"]),
		TotalRanked:   totalRanked,
		Limit:         q.Limit,
		Offset:        q.Offset,
		Entries:       []LeaderboardEntry{},
	}

	// Fast path: pure Redis slice when no filters and knocked-out candidates are excluded
	if decisionFilter == "" && len(reqSkills) == 0 && q.MinScore == 0 && !q.IncludeKnockedOut {
		ids, err := s.rdb.ZRange(ctx, KeyJobRank(jobID), q.Offset, q.Offset+q.Limit-1).Result()
		if err != nil {
			return nil, fmt.Errorf("zrange rank: %w", err)
		}
		entries, err := s.hydrateEntries(ctx, ids, q.Offset+1, true, blind, q.IncludeBreakdown)
		if err != nil {
			return nil, err
		}
		resp.Entries = entries
		return resp, nil
	}

	// Filtered path: stream ranked candidates first, then optionally knocked-out candidates
	matchedCount := int64(0)
	needTotal := q.Offset + q.Limit

	collected, newMatched, err := s.scanFilteredZSet(
		ctx, KeyJobRank(jobID), true, q.MinScore, decisionFilter, reqSkills,
		blind, q.IncludeBreakdown, q.Offset, needTotal, matchedCount,
	)
	if err != nil {
		return nil, err
	}
	resp.Entries = append(resp.Entries, collected...)
	matchedCount = newMatched

	if q.IncludeKnockedOut && int64(len(resp.Entries)) < q.Limit {
		koEntries, _, err := s.scanFilteredZSet(
			ctx, KeyJobKnockedOut(jobID), false, q.MinScore, decisionFilter, reqSkills,
			blind, q.IncludeBreakdown, q.Offset, needTotal, matchedCount,
		)
		if err != nil {
			return nil, err
		}
		resp.Entries = append(resp.Entries, koEntries...)
	}

	return resp, nil
}

func (s *Store) scanFilteredZSet(
	ctx context.Context,
	zsetKey string,
	isRanked bool,
	minScore float64,
	decisionFilter string,
	reqSkills []string,
	blind bool,
	includeBreakdown bool,
	offset int64,
	needTotal int64,
	matchedSoFar int64,
) ([]LeaderboardEntry, int64, error) {
	maxScoreStr := "+inf"
	if minScore > 0 {
		scoreInt := int64(math.Round(minScore * 100))
		maxComp := float64((10000-scoreInt)*scoreStride + (scoreStride - 1))
		maxScoreStr = strconv.FormatFloat(maxComp, 'f', 0, 64)
	}

	const batchSize int64 = 200
	var out []LeaderboardEntry

	for scanOffset := int64(0); matchedSoFar < needTotal; scanOffset += batchSize {
		ids, err := s.rdb.ZRangeByScore(ctx, zsetKey, &goredis.ZRangeBy{
			Min:    "-inf",
			Max:    maxScoreStr,
			Offset: scanOffset,
			Count:  batchSize,
		}).Result()
		if err != nil {
			return nil, matchedSoFar, fmt.Errorf("zrangebyscore %s: %w", zsetKey, err)
		}
		if len(ids) == 0 {
			break
		}

		hashes, err := s.fetchAppHashes(ctx, ids)
		if err != nil {
			return nil, matchedSoFar, err
		}

		for i, id := range ids {
			h := hashes[i]
			if len(h) == 0 {
				continue
			}

			sc := parseScore(h["score"])
			if sc < minScore {
				continue
			}

			dec := strings.ToUpper(h["decision"])
			if dec == "" {
				dec = "NEW"
			}
			if decisionFilter != "" && dec != decisionFilter {
				continue
			}

			if len(reqSkills) > 0 && !hasAllSkills(h, reqSkills) {
				continue
			}

			matchedSoFar++
			if matchedSoFar <= offset {
				continue
			}

			var rankPtr *int64
			if isRanked {
				r := scanOffset + int64(i) + 1
				rankPtr = &r
			}
			out = append(out, buildLeaderboardEntry(id, h, rankPtr, blind, includeBreakdown))
			if matchedSoFar >= needTotal {
				break
			}
		}

		if int64(len(ids)) < batchSize {
			break
		}
	}

	return out, matchedSoFar, nil
}

func (s *Store) hydrateEntries(
	ctx context.Context,
	ids []string,
	startRank int64,
	isRanked bool,
	blind bool,
	includeBreakdown bool,
) ([]LeaderboardEntry, error) {
	if len(ids) == 0 {
		return []LeaderboardEntry{}, nil
	}
	hashes, err := s.fetchAppHashes(ctx, ids)
	if err != nil {
		return nil, err
	}

	entries := make([]LeaderboardEntry, 0, len(ids))
	for i, id := range ids {
		var rankPtr *int64
		if isRanked {
			r := startRank + int64(i)
			rankPtr = &r
		}
		entries = append(entries, buildLeaderboardEntry(id, hashes[i], rankPtr, blind, includeBreakdown))
	}
	return entries, nil
}

func (s *Store) fetchAppHashes(ctx context.Context, ids []string) ([]map[string]string, error) {
	pipe := s.rdb.Pipeline()
	cmds := make([]*goredis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, KeyApp(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != goredis.Nil {
		return nil, fmt.Errorf("pipeline hgetall apps: %w", err)
	}

	out := make([]map[string]string, len(ids))
	for i, cmd := range cmds {
		m, _ := cmd.Result()
		out[i] = m
	}
	return out, nil
}

func buildLeaderboardEntry(appID string, h map[string]string, rank *int64, blind, includeBreakdown bool) LeaderboardEntry {
	name := h["name"]
	if blind {
		name = "Candidate " + appID
	}
	dec := h["decision"]
	if dec == "" {
		dec = "NEW"
	}

	entry := LeaderboardEntry{
		Rank:          rank,
		ApplicationID: appID,
		Name:          name,
		Score:         parseScore(h["score"]),
		Decision:      dec,
		ScoredVersion: int(toInt64(h["scored_version"])),
	}

	if includeBreakdown {
		if raw := h["breakdown"]; raw != "" {
			var bd ScoreBreakdown
			if err := json.Unmarshal([]byte(raw), &bd); err == nil {
				entry.Breakdown = &bd
			}
		}
		entry.MatchedSkills = parseStringSliceJSON(h["matched"])
		entry.MissingSkills = parseStringSliceJSON(h["missing"])
	}

	return entry
}

func hasAllSkills(h map[string]string, reqSkills []string) bool {
	candSet := make(map[string]struct{})
	for _, sk := range parseStringSliceJSON(h["skills"]) {
		candSet[NormalizeSkill(sk)] = struct{}{}
	}
	for _, sk := range parseStringSliceJSON(h["matched"]) {
		candSet[NormalizeSkill(sk)] = struct{}{}
	}
	for _, req := range reqSkills {
		if _, ok := candSet[req]; !ok {
			return false
		}
	}
	return true
}

func parseStringSliceJSON(raw string) []string {
	if raw == "" {
		return []string{}
	}
	var arr []string
	if err := json.Unmarshal([]byte(raw), &arr); err != nil || arr == nil {
		return []string{}
	}
	return arr
}

func parseScore(raw string) float64 {
	f, _ := strconv.ParseFloat(raw, 64)
	return math.Round(f*100) / 100
}
