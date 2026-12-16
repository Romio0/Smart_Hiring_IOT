package repositories

import (
	"context"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type Field[T any] struct {
	Set   bool
	Value T
}

type JobPatch struct {
	Title        Field[string]
	Description  Field[string]
	Location     Field[*string]
	Remote       Field[bool]
	Requirements Field[models.JobRequirements]
	Weights      Field[models.ScoringWeights]
	TopN         Field[int16]
	BlindReview  Field[bool]
	ClosesAt     Field[*time.Time]
}

type JobFilter struct {
	Status *models.JobStatus
	Limit  int
	Offset int
}

type JobRepository interface {
	Create(ctx context.Context, job *models.Job) error
	GetByID(ctx context.Context, jobID int64) (*models.Job, error)
	List(ctx context.Context, filter JobFilter) ([]models.Job, int64, error)
	Update(
		ctx context.Context,
		jobID int64,
		patch JobPatch,
	) (*models.Job, bool, error)

	Close(ctx context.Context, jobID int64) error
	Delete(ctx context.Context, jobID int64) (int64, error)
}
