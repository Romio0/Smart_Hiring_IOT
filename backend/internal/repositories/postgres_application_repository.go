package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresApplicationRepository struct {
	pool *pgxpool.Pool
}

var _ ApplicationRepository = (*PostgresApplicationRepository)(nil)
var _ ScoreBatchRepository = (*PostgresApplicationRepository)(nil)

func NewPostgresApplicationRepository(pool *pgxpool.Pool) *PostgresApplicationRepository {
	return &PostgresApplicationRepository{pool: pool}
}

func mapApplicationCreateError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "23505" && (pgErr.ConstraintName == "applications_pkey" || pgErr.ConstraintName == "applications_job_id_email_key"):
			return ErrApplicationAlreadyExists

		case pgErr.Code == "23503" && pgErr.ConstraintName == "applications_job_id_fkey":
			return ErrJobNotFound
		}
	}

	return fmt.Errorf("create application: %w", err)
}

const applicationColumns = `
	application_id, job_id,
	name, email, phone, location,
	cv_text, cv_sha256, skills,
	years_experience, education,
	processing_status, score, breakdown,
	matched_skills, missing_skills, knocked_out,
	decision, decision_note, scored_version,
	applied_at, scored_at
`

type applicationScanner interface{ Scan(dest ...any) error }

func scanApplication(row applicationScanner) (*models.Application, error) {
	var app models.Application
	var breakdownJSON []byte

	err := row.Scan(
		&app.ApplicationID,
		&app.JobID,
		&app.Name,
		&app.Email,
		&app.Phone,
		&app.Location,
		&app.CVText,
		&app.CVSHA256,
		&app.Skills,
		&app.YearsExperience,
		&app.Education,
		&app.ProcessingStatus,
		&app.Score,
		&breakdownJSON,
		&app.MatchedSkills,
		&app.MissingSkills,
		&app.KnockedOut,
		&app.Decision,
		&app.DecisionNote,
		&app.ScoredVersion,
		&app.AppliedAt,
		&app.ScoredAt,
	)
	if err != nil {
		return nil, err
	}

	if breakdownJSON != nil {
		var breakdown models.ScoreBreakdown
		if err := json.Unmarshal(breakdownJSON, &breakdown); err != nil {
			return nil, fmt.Errorf("decode application breakdown: %w", err)
		}
		app.Breakdown = &breakdown
	}

	return &app, nil
}

func (r *PostgresApplicationRepository) Create(ctx context.Context, application *models.Application) error {
	if application == nil || application.ApplicationID == "" || len(application.ApplicationID) > 64 || application.JobID <= 0 || strings.TrimSpace(application.Name) == "" || strings.TrimSpace(application.Email) == "" || application.CVText == "" || len(application.CVSHA256) != 64 || application.YearsExperience < 0 || application.YearsExperience > 60 || application.AppliedAt.IsZero() {
		return ErrInvalidInput
	}

	email := strings.ToLower(strings.TrimSpace(application.Email))
	skills := application.Skills
	if skills == nil {
		skills = []string{}
	}
	processingStatus := models.ProcessingStatusQueued
	decision := models.DecisionNew

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin create application transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var jobStatus models.JobStatus
	var isExpired bool
	err = tx.QueryRow(
		ctx,
		`SELECT status, (closes_at IS NOT NULL AND closes_at <= NOW())
		 FROM jobs
		 WHERE job_id = $1
		 FOR SHARE`,
		application.JobID,
	).Scan(&jobStatus, &isExpired)

	if errors.Is(err, pgx.ErrNoRows) {
		return ErrJobNotFound
	}

	if err != nil {
		return fmt.Errorf("check application job: %w", err)
	}

	if jobStatus != models.JobStatusOpen || isExpired {
		return ErrJobClosed
	}

	query := `
		INSERT INTO applications (
			application_id, job_id,
			name, email, phone, location,
			cv_text, cv_sha256, skills,
			years_experience, education,
			processing_status, decision, applied_at
		)
		VALUES ($1, $2, $3, $4, $5, $6,$7, $8, $9, $10, $11,$12, $13, $14)
		RETURNING ` + applicationColumns

	created, err := scanApplication(tx.QueryRow(ctx, query, application.ApplicationID, application.JobID, application.Name, email, application.Phone, application.Location, application.CVText, application.CVSHA256, skills, application.YearsExperience, application.Education, processingStatus, decision, application.AppliedAt))

	if err != nil {
		return mapApplicationCreateError(err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit create application: %w", err)
	}

	*application = *created
	return nil
}

func (r *PostgresApplicationRepository) GetByID(ctx context.Context, applicationID string) (*models.Application, error) {
	if strings.TrimSpace(applicationID) == "" {
		return nil, ErrInvalidInput
	}

	app, err := scanApplication(r.pool.QueryRow(
		ctx,
		`SELECT `+applicationColumns+`
		 FROM applications
		 WHERE application_id = $1`,
		applicationID,
	))

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrApplicationNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("get application: %w", err)
	}

	return app, nil
}

func (r *PostgresApplicationRepository) ListByJob(ctx context.Context, filter ApplicationFilter) ([]models.Application, int64, error) {

	if filter.JobID <= 0 || filter.Offset < 0 {
		return nil, 0, ErrInvalidInput
	}

	limit := filter.Limit

	if limit == 0 {
		limit = 50
	}
	if limit < 1 || limit > 500 {
		return nil, 0, ErrInvalidInput
	}

	if filter.MinScore < 0 || filter.MinScore > 100 {
		return nil, 0, ErrInvalidInput
	}

	if filter.ProcessingStatus != nil {
		switch *filter.ProcessingStatus {
		case models.ProcessingStatusQueued,
			models.ProcessingStatusScored,
			models.ProcessingStatusFailed:
		default:
			return nil, 0, ErrInvalidInput
		}
	}

	if filter.Decision != nil {
		switch *filter.Decision {
		case models.DecisionNew,
			models.DecisionShortlisted,
			models.DecisionRejected,
			models.DecisionHired:
		default:
			return nil, 0, ErrInvalidInput
		}
	}

	sort := strings.TrimSpace(filter.Sort)
	if sort == "" {
		sort = "score"
	}

	var orderBy string
	switch sort {
	case "score":
		orderBy = "a.score DESC NULLS LAST, a.applied_at ASC"
	case "applied_at":
		orderBy = "a.applied_at DESC"
	case "name":
		orderBy = "a.name ASC"
	default:
		return nil, 0, ErrInvalidInput
	}

	conditions := []string{"a.job_id = $1"}
	args := []any{filter.JobID}

	addArg := func(value any) string {
		args = append(args, value)
		return fmt.Sprintf("$%d", len(args))
	}

	if filter.ProcessingStatus != nil {
		p := addArg(string(*filter.ProcessingStatus))
		conditions = append(conditions, "a.processing_status = "+p)
	}

	if filter.Decision != nil {
		p := addArg(string(*filter.Decision))
		conditions = append(conditions, "a.decision = "+p)
	}

	if filter.MinScore > 0 {
		p := addArg(filter.MinScore)
		conditions = append(conditions, "COALESCE(a.score, 0) >= "+p)
	}

	if len(filter.Skills) > 0 {
		skills := make([]string, 0, len(filter.Skills))
		for _, skill := range filter.Skills {
			skill = strings.TrimSpace(skill)
			if skill == "" {
				return nil, 0, ErrInvalidInput
			}
			skills = append(skills, skill)
		}

		p := addArg(skills)
		conditions = append(conditions, "a.skills @> "+p+"::text[]")
	}

	if filter.KnockedOut != nil {
		p := addArg(*filter.KnockedOut)
		conditions = append(conditions, "a.knocked_out = "+p)
	}

	if q := strings.TrimSpace(filter.Q); q != "" {
		p := addArg("%" + q + "%")
		conditions = append(conditions, "(a.name ILIKE "+p+" OR a.email ILIKE "+p+")")
	}

	whereClause := strings.Join(conditions, " AND ")
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, fmt.Errorf("begin application list snapshot: %w", err)
	}
	defer tx.Rollback(ctx)

	countQuery := `
		SELECT COUNT(*)
		FROM applications a
		WHERE ` + whereClause

	var total int64
	if err := tx.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count applications: %w", err)
	}

	limitParam := addArg(limit)
	offsetParam := addArg(filter.Offset)
	query := `
		SELECT ` + applicationColumns + `
		FROM applications a
		WHERE ` + whereClause + `
		ORDER BY ` + orderBy + `, a.application_id ASC
		LIMIT ` + limitParam + `
		OFFSET ` + offsetParam

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list applications: %w", err)
	}

	applications := make([]models.Application, 0)

	for rows.Next() {
		app, err := scanApplication(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan application: %w", err)
		}
		applications = append(applications, *app)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate applications: %w", err)
	}
	rows.Close()
	if err := tx.Commit(ctx); err != nil {
		return nil, 0, fmt.Errorf("commit application list snapshot: %w", err)
	}

	return applications, total, nil
}

func (r *PostgresApplicationRepository) ListForRescoring(ctx context.Context, jobID int64, limit int, offset int) ([]models.Application, error) {

	if jobID <= 0 || offset < 0 {
		return nil, ErrInvalidInput
	}

	if limit == 0 {
		limit = 500
	}

	if limit < 1 || limit > 500 {
		return nil, ErrInvalidInput
	}
	query := `
		SELECT ` + applicationColumns + `
		FROM applications
		WHERE job_id = $1
		  AND processing_status <> 'FAILED'
		ORDER BY applied_at ASC, application_id ASC
		LIMIT $2
		OFFSET $3
	`

	rows, err := r.pool.Query(ctx, query, jobID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list applications for rescoring: %w", err)
	}
	defer rows.Close()

	applications := make([]models.Application, 0)
	for rows.Next() {
		app, err := scanApplication(rows)
		if err != nil {
			return nil, fmt.Errorf("scan application for rescoring: %w", err)
		}
		applications = append(applications, *app)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applications for rescoring: %w", err)
	}

	return applications, nil
}

func (r *PostgresApplicationRepository) BatchUpdateScores(ctx context.Context, results []*models.Application) error {
	if len(results) == 0 {
		return nil
	}
	const batchSize = 500
	seen := make(map[string]struct{}, len(results))
	for _, app := range results {
		if app == nil || app.ApplicationID == "" ||
			app.JobID <= 0 || app.Score == nil ||
			*app.Score < 0 || *app.Score > 100 ||
			app.ScoredVersion == nil || *app.ScoredVersion < 1 {
			return ErrInvalidInput
		}
		if _, exists := seen[app.ApplicationID]; exists {
			return ErrInvalidInput
		}
		seen[app.ApplicationID] = struct{}{}
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin batch score update: %w", err)
	}
	defer tx.Rollback(ctx)

	for start := 0; start < len(results); start += batchSize {
		end := start + batchSize
		if end > len(results) {
			end = len(results)
		}

		batch := results[start:end]
		var query strings.Builder
		query.WriteString(`UPDATE applications AS a
			SET processing_status = 'SCORED',
				score = v.score,
				breakdown = v.breakdown,
				matched_skills = v.matched_skills,
				missing_skills = v.missing_skills,
				knocked_out = v.knocked_out,
				scored_version = v.scored_version,
				scored_at = v.scored_at
			FROM (VALUES `)

		args := make([]any, 0, len(batch)*9)

		for i, app := range batch {

			var breakdown []byte
			if app.Breakdown != nil {
				breakdown, err = json.Marshal(app.Breakdown)
				if err != nil {
					return fmt.Errorf("marshal breakdown: %w", err)
				}
			}

			scoredAt := time.Now().UTC()
			if app.ScoredAt != nil {
				scoredAt = app.ScoredAt.UTC()
			}

			if i > 0 {
				query.WriteString(",")
			}

			p := len(args) + 1
			fmt.Fprintf(&query, "($%d::varchar,$%d::bigint,$%d::numeric,$%d::jsonb,$%d::text[],$%d::text[],$%d::boolean,$%d::integer,$%d::timestamptz)", p, p+1, p+2, p+3, p+4, p+5, p+6, p+7, p+8)

			args = append(args, app.ApplicationID, app.JobID, *app.Score, breakdown, app.MatchedSkills, app.MissingSkills, app.KnockedOut, *app.ScoredVersion, scoredAt)
		}

		query.WriteString(`) AS v(
			application_id, job_id, score, breakdown,
			matched_skills, missing_skills, knocked_out,
			scored_version, scored_at
		)
		WHERE a.application_id = v.application_id
		  AND a.job_id = v.job_id
		  AND COALESCE(a.scored_version, 0) <= v.scored_version`)

		if _, err := tx.Exec(ctx, query.String(), args...); err != nil {
			return fmt.Errorf("bulk update scores: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit batch score update: %w", err)
	}
	return nil
}

func (r *PostgresApplicationRepository) UpdateDecision(ctx context.Context, applicationID string, decision models.ApplicationDecision, note *string) error {

	if strings.TrimSpace(applicationID) == "" {
		return ErrInvalidInput
	}
	switch decision {
	case models.DecisionNew,
		models.DecisionShortlisted,
		models.DecisionRejected,
		models.DecisionHired:
	default:
		return ErrInvalidInput
	}

	tag, err := r.pool.Exec(ctx, `
		UPDATE applications
		SET decision = $2, decision_note = $3
		WHERE application_id = $1
	`, applicationID, decision, note)

	if err != nil {
		return fmt.Errorf("update application decision: %w", err)
	}

	if tag.RowsAffected() == 0 {
		return ErrApplicationNotFound
	}

	return nil
}
