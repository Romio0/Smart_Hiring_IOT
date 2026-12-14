package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
)

type LiveStreamStats struct {
	Received int     `json:"received"`
	Scored   int     `json:"scored"`
	Queued   int     `json:"queued"`
	PerSec   float64 `json:"per_sec"`
}

type jobRequirementsDoc struct {
	RequiredSkills []struct {
		Name     string `json:"name"`
		Weight   int    `json:"weight"`
		MustHave bool   `json:"must_have"`
	} `json:"required_skills"`
	NiceToHaveSkills []string `json:"nice_to_have_skills"`
}

func (s *Store) GetJobStats(ctx context.Context, jobID int64) (*JobStatsResponse, error) {
	pipe := s.rdb.Pipeline()
	jobCmd := pipe.HGetAll(ctx, KeyJob(jobID))
	histCmd := pipe.HGetAll(ctx, KeyJobHist(jobID))
	skillsCmd := pipe.HGetAll(ctx, KeyJobSkills(jobID))
	rankCountCmd := pipe.ZCard(ctx, KeyJobRank(jobID))
	koCountCmd := pipe.ZCard(ctx, KeyJobKnockedOut(jobID))
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("read job stats: %w", err)
	}

	jobMeta := jobCmd.Val()
	if len(jobMeta) == 0 {
		return nil, ErrJobNotFound
	}

	funnel := FunnelStats{
		Received:    int(toInt64(jobMeta["received"])),
		Queued:      int(toInt64(jobMeta["queued"])),
		Scored:      int(toInt64(jobMeta["scored"])),
		Failed:      int(toInt64(jobMeta["failed"])),
		KnockedOut:  int(toInt64(jobMeta["knocked_out"])),
		Shortlisted: int(toInt64(jobMeta["shortlisted"])),
		Rejected:    int(toInt64(jobMeta["rejected"])),
		Hired:       int(toInt64(jobMeta["hired"])),
	}

	histRaw := histCmd.Val()
	histogram := make(map[string]int, len(ScoreBuckets))
	for _, b := range ScoreBuckets {
		histogram[b] = int(toInt64(histRaw[b]))
	}

	var summary ScoreSummary
	if funnel.Scored > 0 {
		sum, _ := strconv.ParseFloat(jobMeta["score_sum"], 64)
		summary.Avg = round2(sum / float64(funnel.Scored))
	}

	zKey := KeyJobRank(jobID)
	n := rankCountCmd.Val()
	if n == 0 && koCountCmd.Val() > 0 {
		zKey = KeyJobKnockedOut(jobID)
		n = koCountCmd.Val()
	}
	if n > 0 {
		summary.Max = s.scoreAtZSetIndex(ctx, zKey, 0)
		p50Idx := int64(math.Floor(0.50 * float64(n-1)))
		p90Idx := int64(math.Floor(0.10 * float64(n-1))) // descending set: top 10% = 90th percentile
		summary.P50 = s.scoreAtZSetIndex(ctx, zKey, p50Idx)
		summary.P90 = s.scoreAtZSetIndex(ctx, zKey, p90Idx)
	}

	skillCounts := skillsCmd.Val()
	coverage := []SkillCoverageItem{}
	mostMissing := []MissingSkillItem{}

	var reqDoc jobRequirementsDoc
	if rawReq := jobMeta["requirements"]; rawReq != "" {
		_ = json.Unmarshal([]byte(rawReq), &reqDoc)
	}

	seenJobSkills := make(map[string]struct{})
	addCoverage := func(rawSkill string) {
		norm := NormalizeSkill(rawSkill)
		if norm == "" {
			return
		}
		if _, exists := seenJobSkills[norm]; exists {
			return
		}
		seenJobSkills[norm] = struct{}{}

		cnt := int(toInt64(skillCounts[norm]))
		frac := 0.0
		if funnel.Scored > 0 {
			frac = round4(float64(cnt) / float64(funnel.Scored))
		}
		coverage = append(coverage, SkillCoverageItem{
			Skill:      norm,
			Candidates: cnt,
			Fraction:   frac,
		})
	}

	for _, rs := range reqDoc.RequiredSkills {
		addCoverage(rs.Name)
		norm := NormalizeSkill(rs.Name)
		if norm == "" {
			continue
		}
		cnt := int(toInt64(skillCounts[norm]))
		missing := funnel.Scored - cnt
		if missing < 0 {
			missing = 0
		}
		mostMissing = append(mostMissing, MissingSkillItem{
			Skill:   norm,
			Missing: missing,
		})
	}
	for _, ns := range reqDoc.NiceToHaveSkills {
		addCoverage(ns)
	}

	sort.Slice(mostMissing, func(i, j int) bool {
		if mostMissing[i].Missing != mostMissing[j].Missing {
			return mostMissing[i].Missing > mostMissing[j].Missing
		}
		return mostMissing[i].Skill < mostMissing[j].Skill
	})

	return &JobStatsResponse{
		JobID:                 jobID,
		Funnel:                funnel,
		ScoreHistogram:        histogram,
		Score:                 summary,
		SkillCoverage:         coverage,
		MostMissingRequired:   mostMissing,
		ApplicationsPerMinute: s.appsPerMinute(ctx, jobID),
		ScoredPerSec:          s.scoredPerSec(ctx, jobID),
	}, nil
}

func (s *Store) GetLiveStreamStats(ctx context.Context, jobID int64) (*LiveStreamStats, error) {
	vals, err := s.rdb.HMGet(ctx, KeyJob(jobID), "received", "scored", "queued").Result()
	if err != nil {
		return nil, fmt.Errorf("hmget stream stats: %w", err)
	}
	if len(vals) < 3 || (vals[0] == nil && vals[1] == nil && vals[2] == nil) {
		return nil, ErrJobNotFound
	}
	return &LiveStreamStats{
		Received: int(toInt64(vals[0])),
		Scored:   int(toInt64(vals[1])),
		Queued:   int(toInt64(vals[2])),
		PerSec:   s.scoredPerSec(ctx, jobID),
	}, nil
}

func (s *Store) RecordIngestTick(ctx context.Context, jobID int64, count int64) {
	if count <= 0 {
		return
	}
	key := fmt.Sprintf("job:%d:rate:app:%d", jobID, time.Now().UTC().Unix())
	pipe := s.rdb.Pipeline()
	pipe.IncrBy(ctx, key, count)
	pipe.Expire(ctx, key, 70*time.Second)
	_, _ = pipe.Exec(ctx)
}

func (s *Store) scoredPerSec(ctx context.Context, jobID int64) float64 {
	now := time.Now().UTC().Unix()
	const windowSec = 5
	keys := make([]string, windowSec)
	for i := 0; i < windowSec; i++ {
		keys[i] = fmt.Sprintf("job:%d:rate:scored:%d", jobID, now-int64(i))
	}
	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0
	}
	var total int64
	for _, v := range vals {
		total += toInt64(v)
	}
	return round2(float64(total) / float64(windowSec))
}

func (s *Store) appsPerMinute(ctx context.Context, jobID int64) int {
	now := time.Now().UTC().Unix()
	keys := make([]string, 60)
	for i := 0; i < 60; i++ {
		keys[i] = fmt.Sprintf("job:%d:rate:app:%d", jobID, now-int64(i))
	}
	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0
	}
	var total int64
	for _, v := range vals {
		total += toInt64(v)
	}
	return int(total)
}

func (s *Store) scoreAtZSetIndex(ctx context.Context, zsetKey string, idx int64) float64 {
	ids, err := s.rdb.ZRange(ctx, zsetKey, idx, idx).Result()
	if err != nil || len(ids) == 0 {
		return 0
	}
	raw, err := s.rdb.HGet(ctx, KeyApp(ids[0]), "score").Result()
	if err != nil {
		return 0
	}
	return parseScore(raw)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}
