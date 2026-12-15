package models

import (
	"time"
)

// Application represents a candidate's application for a job
type Application struct {
	ApplicationID string    `json:"application_id"`
	JobID         int64     `json:"job_id"`
	CandidateName string    `json:"candidate_name"`
	Email         string    `json:"email"`
	Phone         string    `json:"phone,omitempty"`
	Location      string    `json:"location,omitempty"`
	CVText        string    `json:"cv_text"`
	Skills        []string  `json:"skills,omitempty"`
	YearsExperience int      `json:"years_experience,omitempty"`
	Education     string    `json:"education,omitempty"`
	ProcessingStatus string   `json:"processing_status"`
	Score         *float64  `json:"score,omitempty"`
	Rank          *int      `json:"rank,omitempty"`
	Decision      string    `json:"decision"`
	Breakdown     ScoreBreakdown `json:"breakdown,omitempty"`
	MatchedSkills []string  `json:"matched_skills,omitempty"`
	MissingSkills []string  `json:"missing_skills,omitempty"`
	KnockedOut    bool      `json:"knocked_out"`
	AppliedAt     time.Time `json:"applied_at"`
	ScoredAt      *time.Time `json:"scored_at,omitempty"`
	JobVersion    int       `json:"job_version"`
	ScoredVersion int       `json:"scored_version"`
}

// ScoreBreakdown represents the score components
type ScoreBreakdown struct {
	Skills         float64 `json:"skills"`
	Experience     float64 `json:"experience"`
	Education      float64 `json:"education"`
	TextSimilarity float64 `json:"text_similarity"`
}

// ApplyWithRequest defines the expected payload for Route 6 and 7
type ApplyWithRequest struct {
	ApplicationID string            `json:"application_id,omitempty"`
	Candidate     CandidateInfo     `json:"candidate"`
	CVText        string            `json:"cv_text"`
	Skills        []string          `json:"skills,omitempty"`
	YearsExperience int              `json:"years_experience,omitempty"`
	Education     string           `json:"education,omitempty"`
	SubmittedAt   *time.Time        `json:"submitted_at,omitempty"`
}

type CandidateInfo struct {
	Name     string `json:"name"`
	Email    string `json:"email"`
	Phone    string `json:"phone,omitempty"`
	Location string `json:"location,omitempty"`
}
