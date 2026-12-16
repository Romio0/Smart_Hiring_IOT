package repositories

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/mail"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/jackc/pgx/v5"
)

const (
	maxApplicationBatchSize = 1000
	maxBatchErrorDetails    = 10
	maxCVTextLength         = 100000
)

type preparedBatchApplication struct {
	index int
	app   *models.Application
}

func applicationValidationCode(app *models.Application) string {
	return applicationValidationCodeWithOptions(app, false)
}

func applicationValidationCodeWithOptions(app *models.Application, allowEmptyCV bool) string {
	if app == nil {
		return "INVALID_APPLICATION"
	}
	if strings.TrimSpace(app.Name) == "" || utf8.RuneCountInString(app.Name) > 120 ||
		utf8.RuneCountInString(strings.TrimSpace(app.ApplicationID)) > 64 ||
		(!allowEmptyCV && strings.TrimSpace(app.CVText) == "") {
		return "INVALID_APPLICATION"
	}
	if utf8.RuneCountInString(app.CVText) > maxCVTextLength {
		return "CV_TOO_LARGE"
	}

	email := strings.TrimSpace(app.Email)
	if email == "" || utf8.RuneCountInString(email) > 254 {
		return "INVALID_EMAIL"
	}
	parsed, err := mail.ParseAddress(email)
	if err != nil || parsed.Address != email || strings.ContainsAny(email, "\r\n\t ") {
		return "INVALID_EMAIL"
	}

	if math.IsNaN(app.YearsExperience) || math.IsInf(app.YearsExperience, 0) ||
		app.YearsExperience < 0 || app.YearsExperience > 60 {
		return "INVALID_EXPERIENCE"
	}
	switch app.Education {
	case "", models.EducationNone, models.EducationHighSchool,
		models.EducationBachelor, models.EducationMaster, models.EducationPhD:
	default:
		return "INVALID_EDUCATION"
	}
	for _, skill := range app.Skills {
		if strings.TrimSpace(skill) == "" {
			return "INVALID_SKILLS"
		}
	}
	if app.Phone != nil && utf8.RuneCountInString(*app.Phone) > 40 {
		return "INVALID_APPLICATION"
	}
	if app.Location != nil && utf8.RuneCountInString(*app.Location) > 120 {
		return "INVALID_APPLICATION"
	}
	return ""
}

func newApplicationID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate application id: %w", err)
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(raw[:])
	return encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" +
		encoded[16:20] + "-" + encoded[20:], nil
}

func prepareBatchApplication(input *models.Application) (*models.Application, string, error) {
	return prepareApplication(input, false)
}

func prepareApplication(input *models.Application, allowEmptyCV bool) (*models.Application, string, error) {
	if code := applicationValidationCodeWithOptions(input, allowEmptyCV); code != "" {
		return nil, code, nil
	}

	app := input.Clone()
	app.Name = strings.TrimSpace(app.Name)
	app.Email = strings.ToLower(strings.TrimSpace(app.Email))

	app.ApplicationID = strings.TrimSpace(app.ApplicationID)
	if app.ApplicationID == "" {
		id, err := newApplicationID()
		if err != nil {
			return nil, "", err
		}
		app.ApplicationID = id
	}

	sum := sha256.Sum256([]byte(app.CVText))
	app.CVSHA256 = hex.EncodeToString(sum[:])
	app.Skills = normalizeSkills(app.Skills)
	if app.Education == "" {
		app.Education = models.EducationNone
	}
	app.ProcessingStatus = models.ProcessingStatusQueued
	app.Score = nil
	app.Breakdown = nil
	app.MatchedSkills = nil
	app.MissingSkills = nil
	app.KnockedOut = false
	app.Decision = models.DecisionNew
	app.DecisionNote = nil
	app.ScoredVersion = nil
	app.ScoredAt = nil
	if app.AppliedAt.IsZero() {
		app.AppliedAt = time.Now().UTC()
	}
	return app, "", nil
}

func (r *PostgresApplicationRepository) CreateBatch(
	ctx context.Context,
	jobID int64,
	applications []*models.Application,
) (*BatchApplicationResult, error) {
	if len(applications) > maxApplicationBatchSize {
		return nil, ErrBatchTooLarge
	}
	if jobID <= 0 || len(applications) == 0 {
		return nil, ErrInvalidInput
	}

	result := &BatchApplicationResult{
		Errors:               make([]BatchApplicationError, 0, maxBatchErrorDetails),
		AcceptedApplications: make([]*models.Application, 0, len(applications)),
	}

	prepared := make([]preparedBatchApplication, 0, len(applications))
	addItemError := func(index int, code string) {
		result.Rejected++
		if len(result.Errors) < maxBatchErrorDetails {
			result.Errors = append(result.Errors, BatchApplicationError{
				Index: index,
				Code:  code,
			})
		}
	}

	for i, input := range applications {
		app, code, err := prepareBatchApplication(input)
		if err != nil {
			return nil, err
		}
		if code != "" {
			addItemError(i, code)
			continue
		}
		app.JobID = jobID
		prepared = append(prepared, preparedBatchApplication{index: i, app: app})
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin batch application transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var jobStatus models.JobStatus
	var isExpired bool
	var jobVersion int32
	err = tx.QueryRow(ctx, `
		SELECT status, (closes_at IS NOT NULL AND closes_at <= NOW()), version
		FROM jobs
		WHERE job_id = $1
		FOR SHARE
	`, jobID).Scan(&jobStatus, &isExpired, &jobVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("check batch application job: %w", err)
	}
	if jobStatus != models.JobStatusOpen || isExpired {
		return nil, ErrJobClosed
	}

	if len(prepared) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit rejected application batch: %w", err)
		}
		return result, nil
	}

	var query strings.Builder
	query.WriteString(`
		INSERT INTO applications (
			application_id, job_id, name, email, phone, location,
			cv_text, cv_sha256, skills, years_experience, education,
			processing_status, decision, applied_at
		) VALUES `)
	args := make([]any, 0, len(prepared)*14)
	for i, entry := range prepared {
		if i > 0 {
			query.WriteByte(',')
		}
		p := len(args) + 1
		fmt.Fprintf(&query,
			"($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d::text[],$%d,$%d,$%d,$%d,$%d)",
			p, p+1, p+2, p+3, p+4, p+5, p+6, p+7, p+8, p+9, p+10, p+11, p+12, p+13,
		)
		app := entry.app
		args = append(args,
			app.ApplicationID, jobID, app.Name, app.Email, app.Phone, app.Location,
			app.CVText, app.CVSHA256, app.Skills, app.YearsExperience, app.Education,
			models.ProcessingStatusQueued, models.DecisionNew, app.AppliedAt,
		)
	}
	query.WriteString(" ON CONFLICT DO NOTHING RETURNING application_id")

	insertedIDs := make(map[string]struct{}, len(prepared))
	rows, err := tx.Query(ctx, query.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("insert batch applications: %w", err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan inserted batch application id: %w", err)
		}
		insertedIDs[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate inserted batch application ids: %w", err)
	}
	rows.Close()

	skippedEntries := make([]preparedBatchApplication, 0)
	skippedIDs := make([]string, 0)
	skippedEmails := make([]string, 0)
	remainingInsertedIDs := make(map[string]struct{}, len(insertedIDs))
	for id := range insertedIDs {
		remainingInsertedIDs[id] = struct{}{}
	}
	for _, entry := range prepared {
		if _, ok := remainingInsertedIDs[entry.app.ApplicationID]; ok {
			entry.app.JobVersion = jobVersion
			result.Accepted++
			result.AcceptedApplications = append(result.AcceptedApplications, entry.app)
			delete(remainingInsertedIDs, entry.app.ApplicationID)
			continue
		}
		skippedEntries = append(skippedEntries, entry)
		skippedIDs = append(skippedIDs, entry.app.ApplicationID)
		skippedEmails = append(skippedEmails, entry.app.Email)
	}

	type existingApplication struct {
		jobID int64
		email string
	}
	existingByID := make(map[string]existingApplication, len(skippedIDs))
	existingByEmail := make(map[string]struct{}, len(skippedEmails))
	if len(skippedIDs) > 0 {
		existingRows, err := tx.Query(ctx, `
			SELECT application_id, job_id, email
			FROM applications
			WHERE application_id = ANY($1::varchar[])
			   OR (job_id = $2 AND email = ANY($3::varchar[]))
		`, skippedIDs, jobID, skippedEmails)
		if err != nil {
			return nil, fmt.Errorf("identify duplicate batch applications: %w", err)
		}
		for existingRows.Next() {
			var id, email string
			var existingJobID int64
			if err := existingRows.Scan(&id, &existingJobID, &email); err != nil {
				existingRows.Close()
				return nil, fmt.Errorf("scan duplicate batch application: %w", err)
			}
			existingByID[id] = existingApplication{jobID: existingJobID, email: email}
			if existingJobID == jobID {
				existingByEmail[email] = struct{}{}
			}
		}
		if err := existingRows.Err(); err != nil {
			existingRows.Close()
			return nil, fmt.Errorf("iterate duplicate batch applications: %w", err)
		}
		existingRows.Close()
	}

	for _, entry := range skippedEntries {
		if existing, ok := existingByID[entry.app.ApplicationID]; ok {
			if existing.jobID == jobID {
				result.Duplicates++
			} else {
				addItemError(entry.index, "INVALID_APPLICATION")
			}
			continue
		}
		if _, ok := existingByEmail[entry.app.Email]; ok {
			addItemError(entry.index, "DUPLICATE_APPLICATION")
			continue
		}
		return nil, fmt.Errorf(
			"unclassified unique conflict for application %q",
			entry.app.ApplicationID,
		)
	}

	sort.Slice(result.Errors, func(i, j int) bool {
		return result.Errors[i].Index < result.Errors[j].Index
	})

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit batch applications: %w", err)
	}
	return result, nil
}
