package repositories

import (
	"context"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type ApplicationFilter struct {
	JobID int64

	ProcessingStatus *models.ProcessingStatus
	Decision         *models.ApplicationDecision

	MinScore   float64
	Skills     []string
	KnockedOut *bool
	Q          string
	Sort       string

	Limit  int
	Offset int
}

type ScoreBatchRepository interface {
	BatchUpdateScores(ctx context.Context, results []*models.Application) error
}

type BatchApplicationError struct {
	Index int    `json:"index"`
	Code  string `json:"code"`
}

type BatchApplicationResult struct {
	Accepted             int                     `json:"accepted"`
	Duplicates           int                     `json:"duplicates"`
	Rejected             int                     `json:"rejected"`
	Errors               []BatchApplicationError `json:"errors"`
	AcceptedApplications []*models.Application   `json:"-"`
}

type ApplicationRepository interface {
	ScoreBatchRepository
	CreateBatch(ctx context.Context, jobID int64, applications []*models.Application) (*BatchApplicationResult, error)

	Create(ctx context.Context, application *models.Application) error
	CreateUnreadableUpload(ctx context.Context, application *models.Application) error

	GetByID(ctx context.Context, applicationID string) (*models.Application, error)

	ListByJob(ctx context.Context, filter ApplicationFilter) ([]models.Application, int64, error)

	ListForRescoring(ctx context.Context, jobID int64, limit int, offset int) ([]models.Application, error)

	UpdateDecision(ctx context.Context, applicationID string, decision models.ApplicationDecision, note *string) error
	MarkFailed(ctx context.Context, applicationID string) error
}
