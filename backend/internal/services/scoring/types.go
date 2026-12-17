package scoring

import "github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"

// CandidateInput carries structured candidate fields and CV text.
// Nil structured fields mean "not supplied" and allow best-effort extraction.
type CandidateInput struct {
	CVText          string
	Skills          []string
	YearsExperience *float64
	Education       *models.EducationLevel
}

// Result is the complete, versioned output consumed by the worker/ranking layer.
type Result struct {
	Score           float64               `json:"score"`
	Breakdown       models.ScoreBreakdown `json:"breakdown"`
	MatchedSkills   []string              `json:"matched_skills"`
	MissingSkills   []string              `json:"missing_skills"`
	KnockedOut      bool                  `json:"knocked_out"`
	JobVersion      int32                 `json:"job_version"`
	Skills          []string              `json:"skills"`
	YearsExperience float64               `json:"years_experience"`
	Education       models.EducationLevel `json:"education"`
}
