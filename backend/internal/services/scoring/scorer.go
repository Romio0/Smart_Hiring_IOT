package scoring

import (
	"errors"
	"math"
	"sort"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

var ErrNilJob = errors.New("job is nil")

// ScoreCandidate evaluates a candidate using the default TF-IDF similarity.
func ScoreCandidate(job *models.Job, candidate CandidateInput) (*Result, error) {
	return ScoreCandidateWithSimilarity(job, candidate, TFIDFSimilarity{})
}

// ScoreCandidateWithSimilarity evaluates a candidate using an injectable
// text similarity provider.
func ScoreCandidateWithSimilarity(
	job *models.Job,
	candidate CandidateInput,
	similarity TextSimilarityProvider,
) (*Result, error) {
	if job == nil {
		return nil, ErrNilJob
	}

	if similarity == nil {
		similarity = TFIDFSimilarity{}
	}

	var skills []string
	if candidate.Skills == nil {
		skills = ExtractSkills(candidate.CVText, job.Requirements)
	} else {
		skills = append([]string{}, candidate.Skills...)
	}

	years := 0.0
	if candidate.YearsExperience != nil {
		years = *candidate.YearsExperience
	} else {
		years = ExtractYearsExperience(candidate.CVText)
	}

	education := models.EducationNone
	if candidate.Education != nil {
		education = *candidate.Education
	} else {
		education = ExtractEducation(candidate.CVText)
	}

	skillsScore, matched, missing, knockedOut := matchSkills(
		job.Requirements,
		skills,
	)

	experience := experienceScore(
		years,
		job.Requirements.MinYearsExperience,
	)

	educationComponent := educationScore(
		education,
		job.Requirements.MinEducation,
	)

	jobText := job.Description

	for _, req := range job.Requirements.RequiredSkills {
		jobText += " " + req.Name
	}

	for _, skill := range job.Requirements.NiceToHaveSkills {
		jobText += " " + skill
	}

	text := similarity.Calculate(jobText, candidate.CVText)

	if math.IsNaN(text) || math.IsInf(text, 0) {
		return nil, errors.New("text similarity is not a valid number")
	}

	text = clamp01(text)

	weights := job.Weights
	if weights == (models.ScoringWeights{}) {
		weights = models.ScoringWeights{
			Skills:         0.5,
			Experience:     0.2,
			Education:      0.1,
			TextSimilarity: 0.2,
		}
	}

	score := 100 * (weights.Skills*skillsScore +
		weights.Experience*experience +
		weights.Education*educationComponent +
		weights.TextSimilarity*text)

	if math.IsNaN(score) || math.IsInf(score, 0) {
		return nil, errors.New("calculated score is not a valid number")
	}

	score = math.Round(score*100) / 100
	score = math.Max(0, math.Min(100, score))

	sort.Strings(matched)
	sort.Strings(missing)

	return &Result{
		Score: score,
		Breakdown: models.ScoreBreakdown{
			Skills:         skillsScore,
			Experience:     experience,
			Education:      educationComponent,
			TextSimilarity: text,
		},
		MatchedSkills:   matched,
		MissingSkills:   missing,
		KnockedOut:      knockedOut,
		JobVersion:      job.Version,
		Skills:          uniqueSorted(skills),
		YearsExperience: years,
		Education:       education,
	}, nil
}

// ScoreApplication is a convenience adapter for the existing shared Application model.
// Its structured fields are treated as supplied; use ScoreCandidate when omission matters.
func ScoreApplication(
	job *models.Job,
	application *models.Application,
) (*Result, error) {
	if application == nil {
		return nil, errors.New("application is nil")
	}

	years := application.YearsExperience
	education := application.Education

	return ScoreCandidate(job, CandidateInput{
		CVText:          application.CVText,
		Skills:          application.Skills,
		YearsExperience: &years,
		Education:       &education,
	})
}

func clamp01(value float64) float64 {
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

func uniqueSorted(values []string) []string {
	set := map[string]bool{}

	for _, value := range values {
		if value = NormalizeSkill(value); value != "" {
			set[value] = true
		}
	}

	out := make([]string, 0, len(set))

	for value := range set {
		out = append(out, value)
	}

	sort.Strings(out)
	return out
}
