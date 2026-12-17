package workers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	redisstore "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/services/scoring"
)

// Narrow interfaces keep the handler easy to test.
type ScoringApplicationRepository interface {
	GetByID(ctx context.Context, applicationID string) (*models.Application, error)
	BatchUpdateScores(ctx context.Context, results []*models.Application) error
	MarkFailed(ctx context.Context, applicationID string) error
}

type ScoringJobRepository interface {
	GetByID(ctx context.Context, jobID int64) (*models.Job, error)
}

type ScoringRankingStore interface {
	GetApplicationHash(ctx context.Context, applicationID string) (map[string]string, error)
	ApplyScoreAtomic(ctx context.Context, update redisstore.ScoreUpdate) (*redisstore.ScoreApplyResult, error)
	MarkApplicationFailed(ctx context.Context, jobID int64, applicationID string) (bool, error)
}

// ScoringApplicationHandler connects Kafka messages to the scoring service
// and persists the resulting score in PostgreSQL and Redis.
type ScoringApplicationHandler struct {
	applications ScoringApplicationRepository
	jobs         ScoringJobRepository
	ranking      ScoringRankingStore
}

func NewScoringApplicationHandler(
	applications ScoringApplicationRepository,
	jobs ScoringJobRepository,
	ranking ScoringRankingStore,
) (*ScoringApplicationHandler, error) {
	if applications == nil {
		return nil, errors.New("application repository is required")
	}
	if jobs == nil {
		return nil, errors.New("job repository is required")
	}
	if ranking == nil {
		return nil, errors.New("ranking store is required")
	}

	return &ScoringApplicationHandler{
		applications: applications,
		jobs:         jobs,
		ranking:      ranking,
	}, nil
}

func (h *ScoringApplicationHandler) HandleApplication(
	ctx context.Context,
	message kafka.ApplicationMessage,
) error {
	if h == nil {
		return errors.New("scoring application handler is nil")
	}
	if ctx == nil {
		return errors.New("application context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := message.Validate(); err != nil {
		return kafka.Permanent(fmt.Errorf("validate application message: %w", err))
	}

	app, err := h.applications.GetByID(ctx, message.ApplicationID)
	if err != nil {
		if errors.Is(err, repositories.ErrApplicationNotFound) {
			return kafka.Permanent(fmt.Errorf(
				"application %s not found in PostgreSQL: %w",
				message.ApplicationID,
				err,
			))
		}

		return fmt.Errorf(
			"load application %s: %w",
			message.ApplicationID,
			err,
		)
	}
	if app == nil {
		return errors.New("application repository returned nil application")
	}
	if app.JobID != message.JobID {
		return kafka.Permanent(fmt.Errorf(
			"application %s belongs to job %d, message references job %d",
			app.ApplicationID,
			app.JobID,
			message.JobID,
		))
	}

	// A permanently failed application should not be scored again.
	// Make sure its Redis state is also marked before acknowledging Kafka.
	if app.ProcessingStatus == models.ProcessingStatusFailed {
		_, err := h.ranking.MarkApplicationFailed(
			ctx,
			app.JobID,
			app.ApplicationID,
		)
		if err != nil {
			return fmt.Errorf("sync failed application to Redis: %w", err)
		}
		return nil
	}

	job, err := h.jobs.GetByID(ctx, message.JobID)
	if errors.Is(err, repositories.ErrJobNotFound) {
		return kafka.Permanent(fmt.Errorf("load job %d: %w", message.JobID, err))
	}
	if err != nil {
		return fmt.Errorf("load job %d: %w", message.JobID, err)
	}
	if job == nil {
		return errors.New("job repository returned nil job")
	}

	// Avoid emitting duplicate scoring events when Kafka redelivers
	// a message whose score was already successfully applied to Redis.
	redisApp, err := h.ranking.GetApplicationHash(ctx, message.ApplicationID)
	if err != nil {
		return fmt.Errorf("load application Redis state: %w", err)
	}
	if scoreAlreadyApplied(redisApp, message.JobID, job.Version) {
		return nil
	}

	candidate := scoring.CandidateInput{
		CVText: message.CVText,
		Skills: cloneSkills(message.Skills),
	}

	if message.YearsExperience != nil {
		years := *message.YearsExperience
		candidate.YearsExperience = &years
	}

	if strings.TrimSpace(message.Education) != "" {
		education := scoring.NormalizeEducation(message.Education)
		candidate.Education = &education
	}

	result, err := scoring.ScoreCandidate(job, candidate)
	if err != nil {
		return h.markApplicationFailed(ctx, app.JobID, app.ApplicationID, err)
	}

	// Copy the scoring result into the existing shared Application model.
	scoredAt := time.Now().UTC()
	score := result.Score
	breakdown := result.Breakdown
	scoredVersion := result.JobVersion

	app.Score = &score
	app.Breakdown = &breakdown
	app.MatchedSkills = append([]string{}, result.MatchedSkills...)
	app.MissingSkills = append([]string{}, result.MissingSkills...)
	app.KnockedOut = result.KnockedOut
	app.Skills = append([]string{}, result.Skills...)
	app.YearsExperience = result.YearsExperience
	app.Education = result.Education
	app.ProcessingStatus = models.ProcessingStatusScored
	app.ScoredVersion = &scoredVersion
	app.ScoredAt = &scoredAt

	// Persist to PostgreSQL first. A failure here must prevent Kafka commit.
	if err := h.applications.BatchUpdateScores(ctx, []*models.Application{app}); err != nil {
		return fmt.Errorf("persist application score: %w", err)
	}

	// Update Redis ranking only after PostgreSQL persistence succeeds.
	redisResult, err := h.ranking.ApplyScoreAtomic(ctx, redisstore.ScoreUpdate{
		JobID:         app.JobID,
		ApplicationID: app.ApplicationID,
		Name:          app.Name,
		Email:         app.Email,
		Score:         result.Score,
		Breakdown: redisstore.ScoreBreakdown{
			Skills:         result.Breakdown.Skills,
			Experience:     result.Breakdown.Experience,
			Education:      result.Breakdown.Education,
			TextSimilarity: result.Breakdown.TextSimilarity,
		},
		MatchedSkills: result.MatchedSkills,
		MissingSkills: result.MissingSkills,
		KnockedOut:    result.KnockedOut,
		JobVersion:    int(result.JobVersion),
		AppliedAt:     app.AppliedAt,
		ScoredAt:      scoredAt,
	})
	if err != nil {
		return fmt.Errorf("apply application score to Redis: %w", err)
	}
	if redisResult == nil {
		return errors.New("Redis returned nil score result")
	}

	// A newer score already exists. The old Kafka message is safe to acknowledge.
	if !redisResult.Applied && redisResult.Reason == redisstore.ReasonStaleVersion {
		return nil
	}
	if !redisResult.Applied {
		return fmt.Errorf("Redis did not apply score: %s", redisResult.Reason)
	}

	return nil
}

func (h *ScoringApplicationHandler) markApplicationFailed(
	ctx context.Context,
	jobID int64,
	applicationID string,
	cause error,
) error {
	if err := h.applications.MarkFailed(ctx, applicationID); err != nil {
		return fmt.Errorf(
			"scoring failed (%v), and marking PostgreSQL application failed also failed: %w",
			cause,
			err,
		)
	}

	if _, err := h.ranking.MarkApplicationFailed(ctx, jobID, applicationID); err != nil {
		return fmt.Errorf("mark failed application in Redis: %w", err)
	}

	// The permanent scoring failure was recorded in both stores.
	// Returning nil allows Kafka to commit this terminal message.
	return nil
}

func scoreAlreadyApplied(
	state map[string]string,
	jobID int64,
	jobVersion int32,
) bool {
	if state["job_id"] != strconv.FormatInt(jobID, 10) {
		return false
	}
	if state["processing_status"] != string(models.ProcessingStatusScored) {
		return false
	}

	version, err := strconv.ParseInt(state["scored_version"], 10, 32)
	return err == nil && version >= int64(jobVersion)
}

// cloneSkills preserves the important distinction between nil and [].
func cloneSkills(skills []string) []string {
	if skills == nil {
		return nil
	}
	return append([]string{}, skills...)
}
