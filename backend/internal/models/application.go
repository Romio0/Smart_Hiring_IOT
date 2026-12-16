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
import "time"

type ProcessingStatus string

const (
	ProcessingStatusQueued ProcessingStatus = "QUEUED"
	ProcessingStatusScored ProcessingStatus = "SCORED"
	ProcessingStatusFailed ProcessingStatus = "FAILED"
)

type ApplicationDecision string

const (
	DecisionNew         ApplicationDecision = "NEW"
	DecisionShortlisted ApplicationDecision = "SHORTLISTED"
	DecisionRejected    ApplicationDecision = "REJECTED"
	DecisionHired       ApplicationDecision = "HIRED"
)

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
type Application struct {
	ApplicationID string `json:"application_id"`
	JobID         int64  `json:"job_id"`

	Name     string  `json:"name"`
	Email    string  `json:"email"`
	Phone    *string `json:"phone"`
	Location *string `json:"location"`

	CVText   string `json:"cv_text"`
	CVSHA256 string `json:"cv_sha256"`

	Skills          []string       `json:"skills"`
	YearsExperience float64        `json:"years_experience"`
	Education       EducationLevel `json:"education"`

	ProcessingStatus ProcessingStatus `json:"processing_status"`

	Score         *float64        `json:"score"`
	Breakdown     *ScoreBreakdown `json:"breakdown"`
	MatchedSkills []string        `json:"matched_skills"`
	MissingSkills []string        `json:"missing_skills"`
	KnockedOut    bool            `json:"knocked_out"`

	Decision     ApplicationDecision `json:"decision"`
	DecisionNote *string             `json:"decision_note"`

	JobVersion    int32      `json:"job_version"`
	ScoredVersion *int32     `json:"scored_version"`
	AppliedAt     time.Time  `json:"applied_at"`
	ScoredAt      *time.Time `json:"scored_at"`
}

func (a *Application) Clone() *Application {
	if a == nil {
		return nil
	}
	clone := *a
	clone.Skills = append([]string(nil), a.Skills...)
	clone.MatchedSkills = append([]string(nil), a.MatchedSkills...)
	clone.MissingSkills = append([]string(nil), a.MissingSkills...)
	if a.Phone != nil {
		v := *a.Phone
		clone.Phone = &v
	}
	if a.Location != nil {
		v := *a.Location
		clone.Location = &v
	}
	if a.Score != nil {
		v := *a.Score
		clone.Score = &v
	}
	if a.Breakdown != nil {
		v := *a.Breakdown
		clone.Breakdown = &v
	}
	if a.DecisionNote != nil {
		v := *a.DecisionNote
		clone.DecisionNote = &v
	}
	if a.ScoredVersion != nil {
		v := *a.ScoredVersion
		clone.ScoredVersion = &v
	}
	if a.ScoredAt != nil {
		v := *a.ScoredAt
		clone.ScoredAt = &v
	}
	return &clone
}
