package scoring

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

// ScoreBatchRepository is the existing persistence boundary implemented by the PostgreSQL repository.
type ScoreBatchRepository interface {
	BatchUpdateScores(ctx context.Context, results []*models.Application) error
}

func ScoreApplication(job *models.Job, app *models.Application) error {
	if job == nil || app == nil {
		return fmt.Errorf("job and application are required")
	}
	if app.JobID != job.JobID {
		return fmt.Errorf("application job_id does not match job")
	}
	if math.Abs(job.Weights.Skills+job.Weights.Experience+job.Weights.Education+job.Weights.TextSimilarity-1) > 0.001 {
		return fmt.Errorf("invalid scoring weights: weights must sum to 1.0")
	}
	if app.Skills == nil {
		app.Skills = []string{}
	}
	if len(app.Skills) == 0 {
		app.Skills = ExtractSkills(app.CVText, job.Requirements)
		app.YearsExperience = ExtractYearsExperience(app.CVText)
		app.Education = ExtractEducation(app.CVText)
	}
	skillScore, matched, missing, knockedOut := CalculateSkills(app.Skills, job.Requirements)
	expScore := CalculateExperience(app.YearsExperience, job.Requirements.MinYearsExperience)
	eduScore := CalculateEducation(app.Education, job.Requirements.MinEducation)
	textScore := TextSimilarity(job.Description+" "+requiredSkillText(job.Requirements), app.CVText)
	total := 100 * (job.Weights.Skills*skillScore + job.Weights.Experience*expScore + job.Weights.Education*eduScore + job.Weights.TextSimilarity*textScore)
	total = math.Round(total*100) / 100
	app.Score = &total
	app.Breakdown = &models.ScoreBreakdown{Skills: skillScore, Experience: expScore, Education: eduScore, TextSimilarity: textScore}
	app.MatchedSkills, app.MissingSkills, app.KnockedOut = matched, missing, knockedOut
	app.ProcessingStatus = models.ProcessingStatusScored
	version := job.Version
	app.ScoredVersion = &version
	now := time.Now().UTC()
	app.ScoredAt = &now
	return nil
}

// ScoreAndPersist scores a batch and stores it through the existing PostgreSQL repository.
func ScoreAndPersist(ctx context.Context, job *models.Job, apps []*models.Application, repo ScoreBatchRepository) error {
	if repo == nil {
		return fmt.Errorf("score repository is required")
	}
	for _, app := range apps {
		if err := ScoreApplication(job, app); err != nil {
			return err
		}
	}
	if len(apps) == 0 {
		return nil
	}
	return repo.BatchUpdateScores(ctx, apps)
}

func requiredSkillText(r models.JobRequirements) string {
	var b strings.Builder
	for _, s := range r.RequiredSkills {
		b.WriteString(" ")
		b.WriteString(s.Name)
	}
	for _, s := range r.NiceToHaveSkills {
		b.WriteString(" ")
		b.WriteString(s)
	}
	return b.String()
}
