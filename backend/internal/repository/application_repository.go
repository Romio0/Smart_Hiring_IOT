package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

type ApplicationRepository struct {
	db *sql.DB
}

func NewApplicationRepository(db *sql.DB) *ApplicationRepository {
	return &ApplicationRepository{db: db}
}

func (r *ApplicationRepository) GetDB() *sql.DB {
	return r.db
}

func (r *ApplicationRepository) Create(ctx context.Context, jobID int64, app *models.Application) error {
	query := `
		INSERT INTO applications (
			application_id, job_id, name, email, phone, location, cv_text, cv_sha256,
			skills, years_experience, education, applied_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`
	// Marshal skills array to JSON format
	var skillsArray []byte
	if len(app.Skills) > 0 {
		skillsArray, _ = json.Marshal(app.Skills)
	} else {
		skillsArray = []byte("[]")
	}

	_, err := r.db.ExecContext(ctx, query,
		app.ApplicationID, jobID, app.CandidateName, app.Email, app.Phone, app.Location, app.CVText,
		"", // Placeholder for cv_sha256 - would be calculated in production
		skillsArray, app.YearsExperience, app.Education, app.AppliedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to create application: %w", err)
	}
	return nil
}

func (r *ApplicationRepository) GetByID(ctx context.Context, appID string) (*models.Application, error) {
	query := `SELECT application_id, job_id, name, email, phone, location, cv_text, skills, years_experience, education,
		processing_status, score, knocked_out, decision, matched_skills, missing_skills, scored_version, applied_at, scored_at FROM applications WHERE application_id = $1`

	row := r.db.QueryRowContext(ctx, query, appID)

	var app models.Application
	var skillsRaw, matchedSkillsRaw, missingSkillsRaw []byte
	var score sql.NullFloat64
	var scoredAt sql.NullTime

	err := row.Scan(
		&app.ApplicationID, &app.JobID, &app.CandidateName, &app.Email, &app.Phone, &app.Location, &app.CVText,
		&skillsRaw, &app.YearsExperience, &app.Education,
		&app.ProcessingStatus, &score, &app.KnockedOut, &app.Decision,
		&matchedSkillsRaw, &missingSkillsRaw, &app.ScoredVersion, &app.AppliedAt, &scoredAt,
	)
	if err != nil {
		return nil, fmt.Errorf("application not found: %w", err)
	}

	// Unmarshal JSON arrays
	json.Unmarshal(skillsRaw, &app.Skills)
	json.Unmarshal(matchedSkillsRaw, &app.MatchedSkills)
	json.Unmarshal(missingSkillsRaw, &app.MissingSkills)

	// Handle nullable score
	if score.Valid {
		app.Score = &score.Float64
	}

	// Handle nullable scored_at
	if scoredAt.Valid {
		app.ScoredAt = &scoredAt.Time
	}

	return &app, nil
}

func (r *ApplicationRepository) UpdateScore(ctx context.Context, appID string, score float64, breakdown *models.ScoreBreakdown, matchedSkills, missingSkills []string, jobVersion int) error {
	now := time.Now()
	query := `UPDATE applications SET score = $1, processing_status = 'SCORED', scored_at = $2, breakdown = $3,
		matched_skills = $4, missing_skills = $5, scored_version = $6 WHERE application_id = $7`

	breakdownRaw, _ := json.Marshal(breakdown)
	matchedSkillsRaw, _ := json.Marshal(matchedSkills)
	missingSkillsRaw, _ := json.Marshal(missingSkills)

	_, err := r.db.ExecContext(ctx, query,
		score, now, breakdownRaw, matchedSkillsRaw, missingSkillsRaw, jobVersion, appID,
	)
	if err != nil {
		return fmt.Errorf("failed to update application score: %w", err)
	}
	return nil
}