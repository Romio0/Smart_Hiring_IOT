package repositories

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
)

func TestCreateBatchRejectsMoreThan1000BeforeDatabaseAccess(t *testing.T) {
	applications := make([]*models.Application, 1001)
	repo := NewPostgresApplicationRepository(nil)
	_, err := repo.CreateBatch(context.Background(), 1, applications)
	if !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}
}

func TestPrepareBatchApplicationAppliesContractDefaults(t *testing.T) {
	input := &models.Application{
		Name:            " Candidate ",
		Email:           " CANDIDATE@Example.com ",
		CVText:          "Go engineer",
		Skills:          []string{" JS ", "javascript", "Golang"},
		YearsExperience: 0,
		AppliedAt:       time.Time{},
	}

	prepared, code, err := prepareBatchApplication(input)
	if err != nil {
		t.Fatalf("prepare application: %v", err)
	}
	if code != "" {
		t.Fatalf("unexpected validation code %q", code)
	}
	if prepared.ApplicationID == "" || len(prepared.ApplicationID) != 36 {
		t.Fatalf("expected generated UUID application_id, got %q", prepared.ApplicationID)
	}
	if prepared.Email != "candidate@example.com" {
		t.Fatalf("expected normalized email, got %q", prepared.Email)
	}
	if prepared.CVSHA256 == "" || len(prepared.CVSHA256) != 64 {
		t.Fatalf("expected generated SHA-256, got %q", prepared.CVSHA256)
	}
	if prepared.Education != models.EducationNone {
		t.Fatalf("expected default education NONE, got %q", prepared.Education)
	}
	if len(prepared.Skills) != 2 || prepared.Skills[0] != "javascript" || prepared.Skills[1] != "go" {
		t.Fatalf("expected canonical deduplicated skills, got %#v", prepared.Skills)
	}
	if prepared.ProcessingStatus != models.ProcessingStatusQueued ||
		prepared.Decision != models.DecisionNew {
		t.Fatalf("unexpected initial application states: status=%q decision=%q",
			prepared.ProcessingStatus, prepared.Decision)
	}
	if prepared.AppliedAt.IsZero() {
		t.Fatal("expected server-generated applied_at")
	}
	if input.ApplicationID != "" || input.Email != " CANDIDATE@Example.com " {
		t.Fatal("batch preparation mutated the input application")
	}
}

func TestApplicationValidationCode(t *testing.T) {
	valid := &models.Application{
		Name:            "Candidate",
		Email:           "candidate@example.com",
		CVText:          "Go engineer",
		YearsExperience: 5,
		Education:       models.EducationBachelor,
	}
	tests := []struct {
		name string
		app  *models.Application
		want string
	}{
		{name: "valid", app: valid, want: ""},
		{name: "nil application", app: nil, want: "INVALID_APPLICATION"},
		{name: "invalid email", app: func() *models.Application {
			v := *valid
			v.Email = "not-an-email"
			return &v
		}(), want: "INVALID_EMAIL"},
		{name: "invalid experience", app: func() *models.Application {
			v := *valid
			v.YearsExperience = 61
			return &v
		}(), want: "INVALID_EXPERIENCE"},
		{name: "invalid education", app: func() *models.Application {
			v := *valid
			v.Education = "INVALID"
			return &v
		}(), want: "INVALID_EDUCATION"},
		{name: "invalid skill", app: func() *models.Application {
			v := *valid
			v.Skills = []string{"go", " "}
			return &v
		}(), want: "INVALID_SKILLS"},
		{name: "CV too large", app: func() *models.Application {
			v := *valid
			v.CVText = string(make([]byte, maxCVTextLength+1))
			return &v
		}(), want: "CV_TOO_LARGE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := applicationValidationCode(tt.app); got != tt.want {
				t.Fatalf("expected %q, got %q", tt.want, got)
			}
		})
	}
}

func TestPostgresApplicationRepositoryCreateBatchIntegration(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	pool, err := postgresdb.NewPool(ctx)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	jobID := time.Now().UnixNano()
	jobRepo := NewPostgresJobRepository(pool)
	appRepo := NewPostgresApplicationRepository(pool)

	job := &models.Job{
		JobID:       jobID,
		Title:       "Batch Intake Integration Test",
		Description: "Test batch application persistence",
		Requirements: models.JobRequirements{
			RequiredSkills: []models.SkillRequirement{
				{Name: "go", Weight: 1},
			},
		},
		Weights: models.ScoringWeights{Skills: 1},
	}
	if err := jobRepo.Create(ctx, job); err != nil {
		t.Fatalf("create job: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM jobs WHERE job_id = $1`, jobID)
	})

	applications := make([]*models.Application, 1000)
	for i := range applications {
		applications[i] = &models.Application{
			ApplicationID:   fmt.Sprintf("batch-%d-%04d", jobID, i),
			JobID:           jobID,
			Name:            fmt.Sprintf("Candidate %d", i),
			Email:           fmt.Sprintf("candidate-%d-%d@example.com", jobID, i),
			CVText:          "Go backend engineer",
			Skills:          []string{"go"},
			YearsExperience: 3,
			Education:       models.EducationBachelor,
		}
	}

	result, err := appRepo.CreateBatch(ctx, jobID, applications)
	if err != nil {
		t.Fatalf("CreateBatch 1000 applications: %v", err)
	}
	if result.Accepted != 1000 || result.Duplicates != 0 || result.Rejected != 0 {
		t.Fatalf("unexpected batch result: accepted=%d duplicates=%d rejected=%d",
			result.Accepted, result.Duplicates, result.Rejected)
	}
	if len(result.AcceptedApplications) != 1000 {
		t.Fatalf("expected 1000 accepted application models, got %d", len(result.AcceptedApplications))
	}
	if result.AcceptedApplications[0].JobVersion != 1 {
		t.Fatalf("expected accepted batch item job_version 1, got %d", result.AcceptedApplications[0].JobVersion)
	}

	var persisted int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM applications WHERE job_id = $1 AND processing_status = 'QUEUED'
	`, jobID).Scan(&persisted); err != nil {
		t.Fatalf("count persisted batch applications: %v", err)
	}
	if persisted != 1000 {
		t.Fatalf("expected 1000 queued applications, got %d", persisted)
	}

	replay, err := appRepo.CreateBatch(ctx, jobID, []*models.Application{applications[0]})
	if err != nil {
		t.Fatalf("replay application batch: %v", err)
	}
	if replay.Accepted != 0 || replay.Duplicates != 1 || replay.Rejected != 0 {
		t.Fatalf("unexpected replay result: accepted=%d duplicates=%d rejected=%d",
			replay.Accepted, replay.Duplicates, replay.Rejected)
	}

	sameID := &models.Application{
		ApplicationID: fmt.Sprintf("batch-same-id-%d", jobID),
		Name:          "Same ID Candidate",
		Email:         fmt.Sprintf("same-id-%d@example.com", jobID),
		CVText:        "Go engineer",
	}
	inRequestReplay, err := appRepo.CreateBatch(ctx, jobID, []*models.Application{sameID, sameID.Clone()})
	if err != nil {
		t.Fatalf("same-request duplicate application_id: %v", err)
	}
	if inRequestReplay.Accepted != 1 || inRequestReplay.Duplicates != 1 || inRequestReplay.Rejected != 0 {
		t.Fatalf("unexpected same-request replay result: accepted=%d duplicates=%d rejected=%d",
			inRequestReplay.Accepted, inRequestReplay.Duplicates, inRequestReplay.Rejected)
	}

	partial, err := appRepo.CreateBatch(ctx, jobID, []*models.Application{
		{
			ApplicationID: fmt.Sprintf("batch-partial-valid-%d", jobID),
			Name:          "Valid Candidate",
			Email:         fmt.Sprintf("valid-partial-%d@example.com", jobID),
			CVText:        "Go engineer",
		},
		{
			ApplicationID: fmt.Sprintf("batch-email-duplicate-%d", jobID),
			Name:          "Duplicate Email",
			Email:         applications[0].Email,
			CVText:        "Go engineer",
		},
		{
			ApplicationID: fmt.Sprintf("batch-invalid-email-%d", jobID),
			Name:          "Invalid Email",
			Email:         "invalid-email",
			CVText:        "Go engineer",
		},
	})
	if err != nil {
		t.Fatalf("CreateBatch partial rejection: %v", err)
	}
	if partial.Accepted != 1 || partial.Duplicates != 0 || partial.Rejected != 2 {
		t.Fatalf("unexpected partial result: accepted=%d duplicates=%d rejected=%d",
			partial.Accepted, partial.Duplicates, partial.Rejected)
	}
	if len(partial.Errors) != 2 ||
		partial.Errors[0] != (BatchApplicationError{Index: 1, Code: "DUPLICATE_APPLICATION"}) ||
		partial.Errors[1] != (BatchApplicationError{Index: 2, Code: "INVALID_EMAIL"}) {
		t.Fatalf("unexpected partial errors: %+v", partial.Errors)
	}

	invalidItems := make([]*models.Application, 12)
	for i := range invalidItems {
		invalidItems[i] = &models.Application{
			ApplicationID: fmt.Sprintf("batch-invalid-%d", i),
			Name:          fmt.Sprintf("Invalid Candidate %d", i),
			Email:         "invalid-email",
			CVText:        "Go engineer",
		}
	}
	limitedErrors, err := appRepo.CreateBatch(ctx, jobID, invalidItems)
	if err != nil {
		t.Fatalf("batch with many invalid items: %v", err)
	}
	if limitedErrors.Accepted != 0 || limitedErrors.Rejected != 12 || len(limitedErrors.Errors) != 10 {
		t.Fatalf("expected 12 rejected and only 10 error details, got accepted=%d rejected=%d errors=%d",
			limitedErrors.Accepted, limitedErrors.Rejected, len(limitedErrors.Errors))
	}

	tooLarge := make([]*models.Application, 1001)
	if _, err := appRepo.CreateBatch(ctx, jobID, tooLarge); !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}

	if err := jobRepo.Close(ctx, jobID); err != nil {
		t.Fatalf("close job: %v", err)
	}
	if _, err := appRepo.CreateBatch(ctx, jobID, []*models.Application{{
		Name: "After Close", Email: "after-close@example.com", CVText: "Go",
	}}); !errors.Is(err, ErrJobClosed) {
		t.Fatalf("expected ErrJobClosed after job close, got %v", err)
	}
}
