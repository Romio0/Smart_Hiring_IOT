package scoring

import (
	"math"
	"strings"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

var educationLevels = map[string]int{
	"NONE":        0,
	"HIGH_SCHOOL": 1,
	"BACHELOR":    2,
	"MASTER":      3,
	"PHD":         4,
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

// NormalizeSkill applies trimming, lowercase and the canonical alias lookup
func NormalizeSkill(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if canonical, ok := skillAliases[s]; ok {
		return canonical
	}
	return s
}

// ScoringResult represents the result of scoring an application
type ScoringResult struct {
	Score         float64             `json:"score"`
	Breakdown     models.ScoreBreakdown `json:"breakdown"`
	MatchedSkills []string            `json:"matched_skills"`
	MissingSkills []string            `json:"missing_skills"`
	KnockedOut    bool                `json:"knocked_out"`
}

// CalculateApplicationScore computes the candidate's score against job specifications
func CalculateApplicationScore(job *models.Job, app *models.Application, textSim float64) ScoringResult {
	// 1. Normalize candidate skills set
	candidateSkillMap := make(map[string]bool)
	for _, s := range app.Skills {
		candidateSkillMap[NormalizeSkill(s)] = true
	}

	// 2. Evaluate Required Skills & Check Knock-out
	var matchedSkills []string
	var missingSkills []string
	knockedOut := false

	totalRequiredWeight := 0
	matchedRequiredWeight := 0

	for _, req := range job.RequiredSkills {
		normReq := NormalizeSkill(req.Name)
		weight := req.Weight
		if weight <= 0 {
			weight = 1
		}
		totalRequiredWeight += weight

		if candidateSkillMap[normReq] {
			matchedRequiredWeight += weight
			matchedSkills = append(matchedSkills, normReq)
		} else {
			missingSkills = append(missingSkills, normReq)
			if req.MustHave {
				knockedOut = true
			}
		}
	}

	requiredFraction := 0.0
	if totalRequiredWeight > 0 {
		requiredFraction = float64(matchedRequiredWeight) / float64(totalRequiredWeight)
	}

	// 3. Evaluate Nice-to-have Skills
	niceFraction := 0.0
	if len(job.NiceToHaveSkills) > 0 {
		matchedNice := 0
		for _, nice := range job.NiceToHaveSkills {
			normNice := NormalizeSkill(nice)
			if candidateSkillMap[normNice] {
				matchedNice++
				matchedSkills = append(matchedSkills, normNice)
			}
		}
		niceFraction = float64(matchedNice) / float64(len(job.NiceToHaveSkills))
	}

	// 4. Skills component fraction
	var skillsScore float64
	if len(job.NiceToHaveSkills) == 0 {
		skillsScore = requiredFraction
	} else {
		skillsScore = 0.85*requiredFraction + 0.15*niceFraction
	}

	// 5. Experience component fraction
	experienceScore := 1.0
	if job.MinYearsExperience > 0 {
		experienceScore = math.Min(1.0, float64(app.YearsExperience)/float64(job.MinYearsExperience))
	}

	// 6. Education component fraction
	educationScore := 1.0
	jobMinEdu := strings.ToUpper(strings.TrimSpace(job.MinEducation))
	if jobMinEdu != "NONE" && jobMinEdu != "" {
		minLevel := educationLevels[jobMinEdu]
		appEdu := strings.ToUpper(strings.TrimSpace(app.Education))
		candLevel := educationLevels[appEdu]
		if minLevel > 0 {
			educationScore = math.Min(1.0, float64(candLevel)/float64(minLevel))
		}
	}

	// 7. Text similarity component
	if textSim < 0 {
		textSim = 0
	} else if textSim > 1 {
		textSim = 1
	}

	// 8. Weights
	w := job.Weights
	if w.Skills == 0 && w.Experience == 0 && w.Education == 0 && w.TextSimilarity == 0 {
		// Use default weights if not set: skills 0.50, experience 0.20, education 0.10, text_similarity 0.20
		w = models.Weights{
			Skills:         0.50,
			Experience:     0.20,
			Education:      0.10,
			TextSimilarity: 0.20,
		}
	}

	totalScore := 100.0 * (w.Skills*skillsScore +
		w.Experience*experienceScore +
		w.Education*educationScore +
		w.TextSimilarity*textSim)

	// Round score to 2 decimal places
	roundedScore := math.Round(totalScore*100) / 100

	return ScoringResult{
		Score: roundedScore,
		Breakdown: models.ScoreBreakdown{
			Skills:         math.Round(skillsScore*100) / 100,
			Experience:     math.Round(experienceScore*100) / 100,
			Education:      math.Round(educationScore*100) / 100,
			TextSimilarity: math.Round(textSim*100) / 100,
		},
		MatchedSkills: matchedSkills,
		MissingSkills: missingSkills,
		KnockedOut:    knockedOut,
	}
}
