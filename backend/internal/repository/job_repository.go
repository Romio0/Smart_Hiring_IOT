package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type JobRepository struct {
	db *sql.DB
}

func NewJobRepository(db *sql.DB) *JobRepository {
	return &JobRepository{db: db}
}

func (r *JobRepository) Create(ctx context.Context, job *models.Job) error {
	reqSkills, _ := json.Marshal(job.RequiredSkills)
	niceSkills, _ := json.Marshal(job.NiceToHaveSkills)
	weights, _ := json.Marshal(job.Weights)

	query := `
		INSERT INTO jobs (
			job_id, title, description, location, remote, requirements,
			nice_skills, weights, top_n, blind_review, status, version, closes_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`
	_, err := r.db.ExecContext(ctx, query,
		job.JobID, job.Title, job.Description, job.Location, job.Remote,
		reqSkills, niceSkills, weights, job.TopN, job.BlindReview, "OPEN", 1, job.ClosesAt,
	)
	if err != nil {
		return fmt.Errorf("failed to create job: %w", err)
	}
	return nil
}

func (r *JobRepository) GetByID(ctx context.Context, jobID int64) (*models.Job, error) {
	query := `SELECT job_id, title, description, location, remote, requirements, nice_skills, weights, top_n, blind_review, status, version, closes_at, created_at, updated_at FROM jobs WHERE job_id = $1`

	row := r.db.QueryRowContext(ctx, query, jobID)

	var job models.Job
	var reqSkillsRaw, niceSkillsRaw, weightsRaw []byte
	var closesAt sql.NullTime

	err := row.Scan(
		&job.JobID, &job.Title, &job.Description, &job.Location, &job.Remote,
		&reqSkillsRaw, &niceSkillsRaw, &weightsRaw, &job.TopN, &job.BlindReview, &job.Status, &job.Version, &closesAt, &job.CreatedAt, &job.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("job not found: %w", err)
	}

	json.Unmarshal(reqSkillsRaw, &job.RequiredSkills)
	json.Unmarshal(niceSkillsRaw, &job.NiceToHaveSkills)
	json.Unmarshal(weightsRaw, &job.Weights)

	if closesAt.Valid {
		job.ClosesAt = &closesAt.Time
	}

	return &job, nil
}

// Update updates a job (used when re-scoring is needed)
func (r *JobRepository) Update(ctx context.Context, job *models.Job) error {
	query := `UPDATE jobs SET title = $1, description = $2, location = $3, remote = $4, requirements = $5,
		nice_skills = $6, weights = $7, top_n = $8, blind_review = $9, status = $10, version = $11, closes_at = $12, updated_at = $13 WHERE job_id = $14`

	reqSkills, _ := json.Marshal(job.RequiredSkills)
	niceSkills, _ := json.Marshal(job.NiceToHaveSkills)
	weights, _ := json.Marshal(job.Weights)

	_, err := r.db.ExecContext(ctx, query,
		job.Title, job.Description, job.Location, job.Remote,
		reqSkills, niceSkills, weights, job.TopN, job.BlindReview, job.Status,
		job.Version, job.ClosesAt, time.Now(), job.JobID,
	)
	if err != nil {
		return fmt.Errorf("failed to update job: %w", err)
	}
	return nil
}

// List returns paginated list of jobs
func (r *JobRepository) List(ctx context.Context, status string, limit, offset int64) ([]*models.Job, int, error) {
	query := "SELECT job_id, title, description, location, remote, requirements, nice_skills, weights, top_n, blind_review, status, version, closes_at, created_at, updated_at FROM jobs"
	args := []interface{}{}

	if status != "all" && status != "" {
		query += " WHERE status = $1"
		args = append(args, status)
	}

	query += " ORDER BY job_id"

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to list jobs: %w", err)
	}
	defer rows.Close()

	var jobs []*models.Job
	for rows.Next() {
		var job models.Job
		var reqSkillsRaw, niceSkillsRaw, weightsRaw []byte
		var closesAt sql.NullTime

		err := rows.Scan(
			&job.JobID, &job.Title, &job.Description, &job.Location, &job.Remote,
			&reqSkillsRaw, &niceSkillsRaw, &weightsRaw, &job.TopN, &job.BlindReview,
			&job.Status, &job.Version, &closesAt, &job.CreatedAt, &job.UpdatedAt,
		)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to scan job: %w", err)
		}

		json.Unmarshal(reqSkillsRaw, &job.RequiredSkills)
		json.Unmarshal(niceSkillsRaw, &job.NiceToHaveSkills)
		json.Unmarshal(weightsRaw, &job.Weights)
		if closesAt.Valid {
			job.ClosesAt = &closesAt.Time
		}

		jobs = append(jobs, &job)
	}


// Count all jobs matching the filter
	// Count all jobs matching the filter
	var count int64
	countQuery := "SELECT COUNT(*) FROM jobs"
	if status != "all" && status != "" {
		countQuery += " WHERE status = $1"
		err := r.db.QueryRowContext(ctx, countQuery, status).Scan(&count)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to count jobs: %w", err)
		}
	} else {
		err := r.db.QueryRowContext(ctx, countQuery).Scan(&count)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to count jobs: %w", err)
		}
	}

	return jobs, int(count), nil
}

// Delete removes a job and all its applications
func (r *JobRepository) Delete(ctx context.Context, jobID int64) (int64, error) {
	// First get count of applications
	var count int64
	err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM applications WHERE job_id = $1", jobID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count applications: %w", err)
	}

	// Delete job
	_, err = r.db.ExecContext(ctx, "DELETE FROM jobs WHERE job_id = $1", jobID)
	if err != nil {
		return 0, fmt.Errorf("failed to delete job: %w", err)
	}

	return count, nil
}
