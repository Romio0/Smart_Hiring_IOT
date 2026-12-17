package repositories

import (
	"context"
	"fmt"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func (r *PostgresJobRepository) BumpVersion(ctx context.Context, jobID int64) (*models.Job, error) {
	if jobID <= 0 {
		return nil, ErrInvalidInput
	}
	tag, err := r.pool.Exec(ctx, `UPDATE jobs SET version = version + 1, updated_at = now() WHERE job_id = $1`, jobID)
	if err != nil {
		return nil, fmt.Errorf("bump job version: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrJobNotFound
	}
	return r.GetByID(ctx, jobID)
}
