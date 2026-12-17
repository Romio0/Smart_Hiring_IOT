package handlers

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/redis"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type jobVersionBumper interface {
	BumpVersion(context.Context, int64) (*models.Job, error)
}

func jobSyncConfig(job *models.Job) redis.JobSyncConfig {
	reqJSON, _ := json.Marshal(job.Requirements)
	weightsJSON, _ := json.Marshal(job.Weights)
	return redis.JobSyncConfig{
		JobID:            job.JobID,
		Title:            job.Title,
		Status:           string(job.Status),
		Version:          int(job.Version),
		RequirementsJSON: string(reqJSON),
		WeightsJSON:      string(weightsJSON),
		TopN:             int(job.TopN),
		BlindReview:      job.BlindReview,
		ClosesAt:         job.ClosesAt,
	}
}

func (h *JobHandlers) EnsureJobCached(ctx context.Context, jobID int64) error {
	if h.cache == nil {
		return errors.New("job cache is not configured")
	}
	job, err := h.repo.GetByID(ctx, jobID)
	if err != nil {
		return err
	}
	return h.cache.SyncCreateJob(ctx, jobSyncConfig(job))
}

func (h *JobHandlers) countersFor(ctx context.Context, jobID int64) (*redis.JobCounters, error) {
	counters, err := h.cache.GetJobCounters(ctx, jobID)
	if !errors.Is(err, redis.ErrJobNotFound) {
		return counters, err
	}
	if err := h.EnsureJobCached(ctx, jobID); err != nil {
		return nil, err
	}
	return h.cache.GetJobCounters(ctx, jobID)
}
