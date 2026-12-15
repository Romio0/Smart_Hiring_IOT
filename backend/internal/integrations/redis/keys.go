package redis

import (
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	KeyJobsIDs  = "jobs:ids"
	KeyJobsOpen = "jobs:open"

	KeyJobsClosed = "jobs:closed_expiry"
	ClosedJobTTL  = 7 * 24 * time.Hour

	MaxChangeFeedLen = 10000

	epoch2020Ms int64 = 1577836800000
	scoreStride int64 = 500_000_000_000
)

var ScoreBuckets = []string{
	"0-10", "10-20", "20-30", "30-40", "40-50",
	"50-60", "60-70", "70-80", "80-90", "90-100",
}

var skillAliases = map[string]string{
	"js":       "javascript",
	"ts":       "typescript",
	"k8s":      "kubernetes",
	"postgres": "postgresql",
	"node":     "nodejs",
	"node.js":  "nodejs",
	"nodejs":   "nodejs",
	"golang":   "go",
	"c#":       "csharp",
	"csharp":   "csharp",
}

func KeyJob(jobID int64) string           { return fmt.Sprintf("job:%d", jobID) }
func KeyJobRank(jobID int64) string       { return fmt.Sprintf("job:%d:rank", jobID) }
func KeyJobKnockedOut(jobID int64) string { return fmt.Sprintf("job:%d:knocked_out", jobID) }
func KeyJobEmails(jobID int64) string     { return fmt.Sprintf("job:%d:emails", jobID) }
func KeyJobChanges(jobID int64) string    { return fmt.Sprintf("job:%d:changes", jobID) }
func KeyJobHist(jobID int64) string       { return fmt.Sprintf("job:%d:hist", jobID) }
func KeyJobSkills(jobID int64) string     { return fmt.Sprintf("job:%d:skills", jobID) }
func KeyJobTop(jobID int64) string        { return fmt.Sprintf("job:%d:top", jobID) }
func KeyJobPub(jobID int64) string        { return fmt.Sprintf("job:%d:pub", jobID) }
func KeyApp(appID string) string          { return "app:" + appID }
func JobOwnedKeys(jobID int64) []string {
	return []string{
		KeyJob(jobID),
		KeyJobRank(jobID),
		KeyJobKnockedOut(jobID),
		KeyJobEmails(jobID),
		KeyJobChanges(jobID),
		KeyJobHist(jobID),
		KeyJobSkills(jobID),
		KeyJobTop(jobID),
	}
}

func CompositeScore(score float64, appliedAt time.Time) float64 {
	if math.IsNaN(score) || score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	scoreInt := int64(math.Round(score * 100))

	relMs := appliedAt.UTC().UnixMilli() - epoch2020Ms
	if relMs < 0 {
		relMs = 0
	}
	if relMs >= scoreStride {
		relMs = scoreStride - 1
	}

	return float64((10000-scoreInt)*scoreStride + relMs)
}

func ScoreBucket(score float64) string {

	if math.IsNaN(score) || score < 0 {
		return ScoreBuckets[0]
	}
	idx := int(score / 10)
	if idx >= len(ScoreBuckets) {
		idx = len(ScoreBuckets) - 1
	}
	return ScoreBuckets[idx]
}

func NormalizeSkill(skill string) string {
	s := strings.ToLower(strings.TrimSpace(skill))
	if canonical, ok := skillAliases[s]; ok {
		return canonical
	}
	return s
}
