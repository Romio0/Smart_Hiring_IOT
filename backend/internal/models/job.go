package models

import (
	"time"
)

// Skill represents a required or nice-to-have skill for a job
type Skill struct {
import "time"

type JobStatus string

const (
	JobStatusOpen   JobStatus = "OPEN"
	JobStatusClosed JobStatus = "CLOSED"
)

type EducationLevel string

const (
	EducationNone       EducationLevel = "NONE"
	EducationHighSchool EducationLevel = "HIGH_SCHOOL"
	EducationBachelor   EducationLevel = "BACHELOR"
	EducationMaster     EducationLevel = "MASTER"
	EducationPhD        EducationLevel = "PHD"
)

type SkillRequirement struct {
	Name     string `json:"name"`
	Weight   int    `json:"weight"`
	MustHave bool   `json:"must_have"`
}

// Weights represents the relative importance of different scoring components
type Weights struct {
type JobRequirements struct {
	RequiredSkills     []SkillRequirement `json:"required_skills"`
	NiceToHaveSkills   []string           `json:"nice_to_have_skills"`
	MinYearsExperience float64            `json:"min_years"`
	MinEducation       EducationLevel     `json:"min_education"`
}

type ScoringWeights struct {
	Skills         float64 `json:"skills"`
	Experience     float64 `json:"experience"`
	Education      float64 `json:"education"`
	TextSimilarity float64 `json:"text_similarity"`
}

// Counters tracks live metrics for a job
type Counters struct {
	Received    int `json:"received"`
	Scored      int `json:"scored"`
	KnockedOut  int `json:"knocked_out"`
	Shortlisted int `json:"shortlisted"`
}

// Job represents a job opening in the system
type Job struct {
	JobID              int64      `json:"job_id"`
	Title              string     `json:"title"`
	Description        string     `json:"description"`
	Location           string     `json:"location"`
	Remote             bool       `json:"remote"`
	RequiredSkills     []Skill    `json:"required_skills"`
	NiceToHaveSkills   []string   `json:"nice_to_have_skills"`
	MinYearsExperience int        `json:"min_years_experience"`
	MinEducation       string     `json:"min_education"`
	Weights            Weights    `json:"weights"`
	TopN               int        `json:"top_n"`
	BlindReview        bool       `json:"blind_review"`
	ClosesAt           *time.Time `json:"closes_at"`
	Status             string     `json:"status"`
	Version            int        `json:"version"`
	Counters           Counters   `json:"counters"`
	ChangeSeq          int64      `json:"change_seq"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// CreateJobRequest defines the expected payload for Route 1
type CreateJobRequest struct {
	JobID              int64      `json:"job_id"`
	Title              string     `json:"title"`
	Description        string     `json:"description"`
	Location           string     `json:"location"`
	Remote             bool       `json:"remote"`
	RequiredSkills     []Skill    `json:"required_skills"`
	NiceToHaveSkills   []string   `json:"nice_to_have_skills"`
	MinYearsExperience int        `json:"min_years_experience"`
	MinEducation       string     `json:"min_education"`
	Weights            *Weights   `json:"weights,omitempty"`
	TopN               *int       `json:"top_n,omitempty"`
	BlindReview        bool       `json:"blind_review"`
	ClosesAt           *time.Time `json:"closes_at,omitempty"`
}

// UpdateJobRequest defines the expected payload for Route 4 (partial update)
type UpdateJobRequest struct {
	Title              *string    `json:"title,omitempty"`
	Description        *string    `json:"description,omitempty"`
	Location           *string    `json:"location,omitempty"`
	Remote             *bool      `json:"remote,omitempty"`
	RequiredSkills     []Skill    `json:"required_skills,omitempty"`
	NiceToHaveSkills   []string   `json:"nice_to_have_skills,omitempty"`
	MinYearsExperience int        `json:"min_years_experience,omitempty"`
	MinEducation       string     `json:"min_education,omitempty"`
	Weights            *Weights   `json:"weights,omitempty"`
	TopN               *int       `json:"top_n,omitempty"`
	BlindReview        bool       `json:"blind_review,omitempty"`
	ClosesAt           *time.Time `json:"closes_at,omitempty"`
type Job struct {
	JobID        int64
	Title        string
	Description  string
	Location     *string
	Remote       bool
	Requirements JobRequirements
	Weights      ScoringWeights
	TopN         int16
	BlindReview  bool
	Status       JobStatus
	Version      int32
	ClosesAt     *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}
