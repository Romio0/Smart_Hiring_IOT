package models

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
