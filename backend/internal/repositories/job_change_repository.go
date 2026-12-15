package repositories

import (
	"context"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type JobChangeRepository interface {
	Append(ctx context.Context, change *models.JobChange) error
}
