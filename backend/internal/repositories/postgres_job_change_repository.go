package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type PostgresJobChangeRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresJobChangeRepository(
	pool *pgxpool.Pool,
) *PostgresJobChangeRepository {
	return &PostgresJobChangeRepository{pool: pool}
}

func isSupportedJobChangeType(
	changeType models.JobChangeType,
) bool {
	switch changeType {
	case models.ChangeTopChanged,
		models.ChangeDecisionChanged,
		models.ChangeJobUpdated,
		models.ChangeRescoreCompleted,
		models.ChangeJobClosed:
		return true
	default:
		return false
	}
}

func (r *PostgresJobChangeRepository) Append(
	ctx context.Context,
	change *models.JobChange,
) error {
	if change == nil ||
		change.JobID <= 0 ||
		change.Seq <= 0 ||
		change.Payload == nil {
		return ErrInvalidInput
	}

	if !isSupportedJobChangeType(change.Type) {
		return ErrUnsupportedJobChangeType
	}

	payloadJSON, err := json.Marshal(change.Payload)
	if err != nil {
		return fmt.Errorf("encode job change payload: %w", err)
	}

	ts := change.Ts
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	_, err = r.pool.Exec(
		ctx,
		`
		INSERT INTO job_changes (
			job_id,
			seq,
			type,
			payload,
			ts
		)
		VALUES ($1, $2, $3, $4, $5)
		`,
		change.JobID,
		change.Seq,
		string(change.Type),
		payloadJSON,
		ts,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			switch {
			case pgErr.Code == "23503" &&
				pgErr.ConstraintName == "fk_job_changes_job":
				return ErrJobNotFound

			case pgErr.Code == "23505" &&
				pgErr.ConstraintName == "job_changes_pkey":
				return ErrJobChangeAlreadyExists
			}
		}

		return fmt.Errorf("append job change: %w", err)
	}

	return nil
}

var _ JobChangeRepository = (*PostgresJobChangeRepository)(nil)
