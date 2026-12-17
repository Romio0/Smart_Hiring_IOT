package workers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

const (
	rescoreBatchSize    = 500
	rescorePollInterval = time.Second
	rescoreWaitTimeout  = 10 * time.Minute
)

type RescoreApplicationRepository interface {
	ListForRescoring(
		ctx context.Context,
		jobID int64,
		limit int,
		offset int,
	) ([]models.Application, error)
}

type RescoreJobRepository interface {
	GetByID(ctx context.Context, jobID int64) (*models.Job, error)
}

type RescorePublisher interface {
	PublishApplications(
		ctx context.Context,
		messages []kafka.ApplicationMessage,
	) error
}

type RescoreEventStore interface {
	GetApplicationHash(
		ctx context.Context,
		applicationID string,
	) (map[string]string, error)

	EmitRescoreCompleted(
		ctx context.Context,
		jobID int64,
		version int,
		rescored int64,
	) (int64, error)
}

type RescoreCoordinator struct {
	applications RescoreApplicationRepository
	jobs         RescoreJobRepository
	publisher    RescorePublisher
	events       RescoreEventStore

	batchSize    int
	pollInterval time.Duration
	waitTimeout  time.Duration
}

func NewRescoreCoordinator(
	applications RescoreApplicationRepository,
	jobs RescoreJobRepository,
	publisher RescorePublisher,
	events RescoreEventStore,
) (*RescoreCoordinator, error) {
	if applications == nil {
		return nil, errors.New("rescore application repository is required")
	}
	if jobs == nil {
		return nil, errors.New("rescore job repository is required")
	}
	if publisher == nil {
		return nil, errors.New("rescore publisher is required")
	}
	if events == nil {
		return nil, errors.New("rescore event store is required")
	}

	return &RescoreCoordinator{
		applications: applications,
		jobs:         jobs,
		publisher:    publisher,
		events:       events,
		batchSize:    rescoreBatchSize,
		pollInterval: rescorePollInterval,
		waitTimeout:  rescoreWaitTimeout,
	}, nil
}

// HandleRescore coordinates a full rescore for one job version.
func (c *RescoreCoordinator) HandleRescore(
	ctx context.Context,
	message kafka.RescoreMessage,
) error {
	if c == nil {
		return errors.New("rescore coordinator is nil")
	}
	if ctx == nil {
		return errors.New("rescore context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := message.Validate(); err != nil {
		return fmt.Errorf("validate rescore message: %w", err)
	}

	job, err := c.jobs.GetByID(ctx, message.JobID)
	if err != nil {
		return fmt.Errorf("load job %d for rescore: %w", message.JobID, err)
	}
	if job == nil {
		return errors.New("job repository returned nil job")
	}

	// A newer job version supersedes this request.
	if job.Version > message.Version {
		return nil
	}
	if job.Version < message.Version {
		return fmt.Errorf(
			"rescore version %d is ahead of current job version %d",
			message.Version,
			job.Version,
		)
	}

	if err := c.publishPendingApplications(ctx, message); err != nil {
		return err
	}

	waitCtx, cancel := context.WithTimeout(ctx, c.waitTimeout)
	defer cancel()

	rescored, err := c.waitForCompletion(
		waitCtx,
		message.JobID,
		message.Version,
	)
	if err != nil {
		return fmt.Errorf("wait for job %d rescore completion: %w", message.JobID, err)
	}

	// Check that this version was not superseded while workers were processing.
	latestJob, err := c.jobs.GetByID(waitCtx, message.JobID)
	if err != nil {
		return fmt.Errorf("verify job version after rescore: %w", err)
	}
	if latestJob == nil {
		return errors.New("job repository returned nil job after rescore")
	}
	if latestJob.Version > message.Version {
		return nil
	}
	if latestJob.Version < message.Version {
		return errors.New("job version changed unexpectedly during rescore")
	}

	if _, err := c.events.EmitRescoreCompleted(
		waitCtx,
		message.JobID,
		int(message.Version),
		rescored,
	); err != nil {
		return fmt.Errorf("emit rescore completed event: %w", err)
	}

	return nil
}

// publishPendingApplications fans out applications that have not reached
// the requested score version yet.
func (c *RescoreCoordinator) publishPendingApplications(
	ctx context.Context,
	request kafka.RescoreMessage,
) error {
	offset := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		applications, err := c.applications.ListForRescoring(
			ctx,
			request.JobID,
			c.batchSize,
			offset,
		)
		if err != nil {
			return fmt.Errorf("list applications for rescore: %w", err)
		}

		if len(applications) == 0 {
			break
		}

		messages := make([]kafka.ApplicationMessage, 0, len(applications))

		for _, app := range applications {
			if app.JobID != request.JobID {
				return fmt.Errorf(
					"application %s belongs to job %d, expected job %d",
					app.ApplicationID,
					app.JobID,
					request.JobID,
				)
			}

			if app.JobVersion > request.Version {
				return errors.New("job version changed during rescore fan-out")
			}

			if app.ScoredVersion != nil &&
				*app.ScoredVersion >= request.Version {
				continue
			}

			message, err := applicationMessageFromModel(app)
			if err != nil {
				return fmt.Errorf(
					"build rescore application message %s: %w",
					app.ApplicationID,
					err,
				)
			}

			messages = append(messages, message)
		}

		if len(messages) > 0 {
			if err := c.publisher.PublishApplications(ctx, messages); err != nil {
				return fmt.Errorf(
					"publish rescore application batch at offset %d: %w",
					offset,
					err,
				)
			}
		}

		if len(applications) < c.batchSize {
			break
		}

		offset += len(applications)
	}

	return nil
}

// applicationMessageFromModel rebuilds the application event from its
// durable PostgreSQL record for the scoring worker.
func applicationMessageFromModel(
	app models.Application,
) (kafka.ApplicationMessage, error) {
	if strings.TrimSpace(app.ApplicationID) == "" {
		return kafka.ApplicationMessage{}, errors.New("application_id is required")
	}
	if app.JobID <= 0 {
		return kafka.ApplicationMessage{}, errors.New("job_id must be positive")
	}
	if app.AppliedAt.IsZero() {
		return kafka.ApplicationMessage{}, errors.New("application applied_at is required")
	}

	var yearsExperience *float64
	if app.YearsExperience > 0 {
		value := app.YearsExperience
		yearsExperience = &value
	}

	education := strings.TrimSpace(string(app.Education))
	if strings.EqualFold(education, string(models.EducationNone)) {
		education = ""
	}

	return kafka.ApplicationMessage{
		ApplicationID: app.ApplicationID,
		Candidate: kafka.Candidate{
			Name:     app.Name,
			Email:    app.Email,
			Phone:    optionalString(app.Phone),
			Location: optionalString(app.Location),
		},
		CVText:          app.CVText,
		Skills:          cloneSkills(app.Skills),
		YearsExperience: yearsExperience,
		Education:       education,
		JobID:           app.JobID,
		ReceivedAt:      app.AppliedAt,
	}, nil
}

func optionalString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (c *RescoreCoordinator) waitForCompletion(
	ctx context.Context,
	jobID int64,
	version int32,
) (int64, error) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	for {
		complete, count, err := c.allApplicationsScored(ctx, jobID, version)
		if err != nil {
			return 0, err
		}

		if complete {
			return count, nil
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
	}
}

// allApplicationsScored verifies both durable PostgreSQL state and the
// corresponding Redis ranking state before declaring the job complete.
func (c *RescoreCoordinator) allApplicationsScored(
	ctx context.Context,
	jobID int64,
	version int32,
) (bool, int64, error) {
	offset := 0
	var total int64

	for {
		if err := ctx.Err(); err != nil {
			return false, total, err
		}

		applications, err := c.applications.ListForRescoring(
			ctx,
			jobID,
			c.batchSize,
			offset,
		)
		if err != nil {
			return false, total, fmt.Errorf(
				"check PostgreSQL rescore progress: %w",
				err,
			)
		}

		if len(applications) == 0 {
			break
		}

		for _, app := range applications {
			total++

			if app.ScoredVersion == nil || *app.ScoredVersion < version {
				return false, total, nil
			}

			redisState, err := c.events.GetApplicationHash(
				ctx,
				app.ApplicationID,
			)
			if err != nil {
				return false, total, fmt.Errorf(
					"check Redis score for application %s: %w",
					app.ApplicationID,
					err,
				)
			}

			if !redisApplicationScoredAtVersion(
				redisState,
				jobID,
				version,
			) {
				return false, total, nil
			}
		}

		if len(applications) < c.batchSize {
			break
		}

		offset += len(applications)
	}

	return true, total, nil
}

func redisApplicationScoredAtVersion(
	state map[string]string,
	jobID int64,
	version int32,
) bool {
	if state["job_id"] != strconv.FormatInt(jobID, 10) {
		return false
	}
	if state["processing_status"] != string(models.ProcessingStatusScored) {
		return false
	}

	scoredVersion, err := strconv.ParseInt(state["scored_version"], 10, 32)
	if err != nil {
		return false
	}

	return scoredVersion >= int64(version)
}
