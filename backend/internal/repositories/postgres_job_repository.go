package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type PostgresJobRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresJobRepository(pool *pgxpool.Pool) *PostgresJobRepository {
	return &PostgresJobRepository{pool: pool}
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(row rowScanner) (*models.Job, error) {
	var job models.Job
	var requirementsJSON []byte
	var weightsJSON []byte

	err := row.Scan(
		&job.JobID,
		&job.Title,
		&job.Description,
		&job.Location,
		&job.Remote,
		&requirementsJSON,
		&weightsJSON,
		&job.TopN,
		&job.BlindReview,
		&job.Status,
		&job.Version,
		&job.ClosesAt,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	if err := json.Unmarshal(requirementsJSON, &job.Requirements); err != nil {
		return nil, fmt.Errorf("decode job requirements: %w", err)
	}
	job.Requirements = normalizeJobRequirements(job.Requirements)

	if err := json.Unmarshal(weightsJSON, &job.Weights); err != nil {
		return nil, fmt.Errorf("decode job weights: %w", err)
	}

	return &job, nil
}

const jobColumns = `
	job_id, title, description, location, remote,
	requirements, weights, top_n, blind_review, status,
	version, closes_at, created_at, updated_at
`

func (r *PostgresJobRepository) Create(ctx context.Context, job *models.Job) error {
	if job == nil || job.JobID <= 0 || job.Title == "" || job.Description == "" {
		return ErrInvalidInput
	}

	requirements := normalizeJobRequirements(job.Requirements)
	requirementsJSON, err := json.Marshal(requirements)
	if err != nil {
		return fmt.Errorf("encode job requirements: %w", err)
	}

	weightsJSON, err := json.Marshal(job.Weights)
	if err != nil {
		return fmt.Errorf("encode job weights: %w", err)
	}

	topN := job.TopN
	if topN == 0 {
		topN = 10
	}

	query := `
		INSERT INTO jobs (job_id, title, description, location, remote,requirements, weights, top_n, blind_review, closes_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		RETURNING ` + jobColumns

	created, err := scanJob(r.pool.QueryRow(
		ctx,
		query,
		job.JobID,
		job.Title,
		job.Description,
		job.Location,
		job.Remote,
		requirementsJSON,
		weightsJSON,
		topN,
		job.BlindReview,
		job.ClosesAt,
	))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrJobAlreadyExists
		}
		return fmt.Errorf("create job: %w", err)
	}

	*job = *created
	return nil
}

func (r *PostgresJobRepository) GetByID(ctx context.Context, jobID int64) (*models.Job, error) {
	if jobID <= 0 {
		return nil, ErrInvalidInput
	}

	job, err := scanJob(r.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE job_id = $1`, jobID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}

	return job, nil
}

func (r *PostgresJobRepository) List(ctx context.Context, filter JobFilter) ([]models.Job, int64, error) {
	limit := filter.Limit
	if limit == 0 {
		limit = 50
	}

	if limit < 1 || limit > 500 || filter.Offset < 0 {
		return nil, 0, ErrInvalidInput
	}

	var status *string
	if filter.Status != nil {
		value := string(*filter.Status)
		if value != string(models.JobStatusOpen) &&
			value != string(models.JobStatusClosed) {
			return nil, 0, ErrInvalidInput
		}
		status = &value
	}

	var total int64
	err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE ($1::text IS NULL OR status = $1)`, status).Scan(&total)
	if err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}

	rows, err := r.pool.Query(
		ctx,
		`SELECT `+jobColumns+`
		 FROM jobs
		 WHERE ($1::text IS NULL OR status = $1)
		 ORDER BY job_id
		 LIMIT $2 OFFSET $3`,
		status,
		limit,
		filter.Offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]models.Job, 0)
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan job: %w", err)
		}
		jobs = append(jobs, *job)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate jobs: %w", err)
	}

	return jobs, total, nil
}

func (r *PostgresJobRepository) Update(ctx context.Context, jobID int64, patch JobPatch) (*models.Job, bool, error) {
	if jobID <= 0 {
		return nil, false, ErrInvalidInput
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin update job transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	current, err := scanJob(tx.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE job_id = $1 FOR UPDATE`, jobID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, ErrJobNotFound
	}
	if err != nil {
		return nil, false, fmt.Errorf("lock job: %w", err)
	}

	updated := *current

	if patch.Title.Set {
		updated.Title = patch.Title.Value
	}
	if patch.Description.Set {
		updated.Description = patch.Description.Value
	}
	if patch.Location.Set {
		updated.Location = patch.Location.Value
	}
	if patch.Remote.Set {
		updated.Remote = patch.Remote.Value
	}
	if patch.Requirements.Set {
		updated.Requirements = patch.Requirements.Value
	}
	if patch.Weights.Set {
		updated.Weights = patch.Weights.Value
	}
	if patch.TopN.Set {
		updated.TopN = patch.TopN.Value
	}
	if patch.BlindReview.Set {
		updated.BlindReview = patch.BlindReview.Value
	}
	if patch.ClosesAt.Set {
		updated.ClosesAt = patch.ClosesAt.Value
	}
	if updated.Title == "" || updated.Description == "" {
		return nil, false, ErrInvalidInput
	}

	updated.Requirements = normalizeJobRequirements(updated.Requirements)
	scoringChanged := current.Description != updated.Description || !reflect.DeepEqual(current.Requirements, updated.Requirements) || !reflect.DeepEqual(current.Weights, updated.Weights)

	if scoringChanged {
		updated.Version++
	}

	requirementsJSON, err := json.Marshal(updated.Requirements)
	if err != nil {
		return nil, false, fmt.Errorf("encode job requirements: %w", err)
	}

	weightsJSON, err := json.Marshal(updated.Weights)
	if err != nil {
		return nil, false, fmt.Errorf("encode job weights: %w", err)
	}

	query := `
		UPDATE jobs SET
			title = $2,
			description = $3,
			location = $4,
			remote = $5,
			requirements = $6,
			weights = $7,
			top_n = $8,
			blind_review = $9,
			closes_at = $10,
			version = $11,
			updated_at = now()
		WHERE job_id = $1
		RETURNING ` + jobColumns

	result, err := scanJob(tx.QueryRow(ctx, query, jobID, updated.Title, updated.Description, updated.Location, updated.Remote, requirementsJSON, weightsJSON, updated.TopN, updated.BlindReview, updated.ClosesAt, updated.Version))
	if err != nil {
		return nil, false, fmt.Errorf("update job: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit update job: %w", err)
	}

	return result, scoringChanged, nil
}

func (r *PostgresJobRepository) Close(ctx context.Context, jobID int64) error {
	if jobID <= 0 {
		return ErrInvalidInput
	}

	tag, err := r.pool.Exec(
		ctx,
		`UPDATE jobs
		 SET status = 'CLOSED', updated_at = now()
		 WHERE job_id = $1 AND status <> 'CLOSED'`,
		jobID,
	)
	if err != nil {
		return fmt.Errorf("close job: %w", err)
	}

	if tag.RowsAffected() == 0 {
		var exists bool
		err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE job_id = $1)`, jobID).Scan(&exists)
		if err != nil {
			return fmt.Errorf("check job existence: %w", err)
		}
		if !exists {
			return ErrJobNotFound
		}
	}

	return nil
}

func (r *PostgresJobRepository) Delete(ctx context.Context, jobID int64) (int64, error) {
	if jobID <= 0 {
		return 0, ErrInvalidInput
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin delete job transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var exists int
	err = tx.QueryRow(ctx, `SELECT 1 FROM jobs WHERE job_id = $1 FOR UPDATE`, jobID).Scan(&exists)

	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrJobNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("lock job for deletion: %w", err)
	}

	var applicationsDeleted int64
	err = tx.QueryRow(ctx, `SELECT COUNT(*) FROM applications WHERE job_id = $1`, jobID).Scan(&applicationsDeleted)
	if err != nil {
		return 0, fmt.Errorf("count applications: %w", err)
	}

	tag, err := tx.Exec(ctx, `DELETE FROM jobs WHERE job_id = $1`, jobID)
	if err != nil {
		return 0, fmt.Errorf("delete job: %w", err)
	}

	if tag.RowsAffected() != 1 {
		return 0, ErrJobNotFound
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit delete job: %w", err)
	}

	return applicationsDeleted, nil
}
