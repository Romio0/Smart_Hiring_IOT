package redis

import "time"

type ScoreBreakdown struct {
	Skills         float64 `json:"skills"`
	Experience     float64 `json:"experience"`
	Education      float64 `json:"education"`
	TextSimilarity float64 `json:"text_similarity"`
}

type ScoreUpdate struct {
	JobID         int64
	ApplicationID string
	Name          string
	Email         string
	Score         float64
	Breakdown     ScoreBreakdown
	MatchedSkills []string
	MissingSkills []string
	KnockedOut    bool
	JobVersion    int
	AppliedAt     time.Time
	ScoredAt      time.Time
}

const ReasonStaleVersion = "STALE_VERSION"

type ScoreApplyResult struct {
	Applied         bool
	Reason          string
	Rank            *int64
	ScoredEventJSON string
	TopChangedJSON  string
	TopChangedSeq   int64
}

type LeaderboardQuery struct {
	Limit             int64
	Offset            int64
	MinScore          float64
	Decision          string
	Skills            []string
	IncludeKnockedOut bool
	IncludeBreakdown  bool
}

type LeaderboardEntry struct {
	Rank          *int64          `json:"rank"`
	ApplicationID string          `json:"application_id"`
	Name          string          `json:"name"`
	Score         float64         `json:"score"`
	Decision      string          `json:"decision"`
	ScoredVersion int             `json:"scored_version"`
	Breakdown     *ScoreBreakdown `json:"breakdown,omitempty"`
	MatchedSkills []string        `json:"matched_skills,omitempty"`
	MissingSkills []string        `json:"missing_skills,omitempty"`
}
type LeaderboardResponse struct {
	JobID         int64              `json:"job_id"`
	JobVersion    int                `json:"job_version"`
	ChangeSeq     int64              `json:"change_seq"`
	GeneratedAt   string             `json:"generated_at"`
	TotalReceived int64              `json:"total_received"`
	TotalScored   int64              `json:"total_scored"`
	TotalRanked   int64              `json:"total_ranked"`
	Limit         int64              `json:"limit"`
	Offset        int64              `json:"offset"`
	Entries       []LeaderboardEntry `json:"entries"`
}
type TopEntry struct {
	Rank          int64   `json:"rank"`
	ApplicationID string  `json:"application_id"`
	Name          string  `json:"name"`
	Score         float64 `json:"score"`
}

type ChangesResponse struct {
	JobID     int64            `json:"job_id"`
	NextSeq   int64            `json:"next_seq"`
	Truncated bool             `json:"truncated"`
	Changes   []map[string]any `json:"changes"`
}

type JobStatsResponse struct {
	JobID                 int64               `json:"job_id"`
	Funnel                FunnelStats         `json:"funnel"`
	ScoreHistogram        map[string]int      `json:"score_histogram"`
	Score                 ScoreSummary        `json:"score"`
	SkillCoverage         []SkillCoverageItem `json:"skill_coverage"`
	MostMissingRequired   []MissingSkillItem  `json:"most_missing_required"`
	ApplicationsPerMinute int                 `json:"applications_per_minute"`
	ScoredPerSec          float64             `json:"scored_per_sec"`
}

type FunnelStats struct {
	Received    int `json:"received"`
	Queued      int `json:"queued"`
	Scored      int `json:"scored"`
	Failed      int `json:"failed"`
	KnockedOut  int `json:"knocked_out"`
	Shortlisted int `json:"shortlisted"`
	Rejected    int `json:"rejected"`
	Hired       int `json:"hired"`
}

type ScoreSummary struct {
	Avg float64 `json:"avg"`
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	Max float64 `json:"max"`
}

type SkillCoverageItem struct {
	Skill      string  `json:"skill"`
	Candidates int     `json:"candidates"`
	Fraction   float64 `json:"fraction"`
}

type MissingSkillItem struct {
	Skill   string `json:"skill"`
	Missing int    `json:"missing"`
}
