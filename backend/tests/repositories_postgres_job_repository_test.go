package tests

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	postgresdb "github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/postgres"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/models"
	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/repositories"
)

func TestPostgresJobRepositoryIntegration(t *testing.T) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := postgresdb.NewPool(ctx)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	repo := repositories.NewPostgresJobRepository(pool)

	baseID := time.Now().UnixNano()
	jobID := baseID
	secondJobID := baseID + 1

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cleanupCancel()

		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM job_changes WHERE job_id IN ($1, $2)`,
			jobID,
			secondJobID,
		)
		_, _ = pool.Exec(
			cleanupCtx,
			`DELETE FROM jobs WHERE job_id IN ($1, $2)`,
			jobID,
			secondJobID,
		)
	})

	requirements := models.JobRequirements{
		RequiredSkills: []models.SkillRequirement{
			{Name: "go", Weight: 5, MustHave: true},
		},
		NiceToHaveSkills:   []string{"docker"},
		MinYearsExperience: 2,
		MinEducation:       models.EducationBachelor,
	}

	weights := models.ScoringWeights{
		Skills:         0.4,
		Experience:     0.3,
		Education:      0.2,
		TextSimilarity: 0.1,
	}

	job := &models.Job{
		JobID:        jobID,
		Title:        "Backend Engineer",
		Description:  "Go backend developer",
		Requirements: requirements,
		Weights:      weights,
	}

	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if job.Status != models.JobStatusOpen {
		t.Errorf("expected OPEN status, got %q", job.Status)
	}
	if job.Version != 1 {
		t.Errorf("expected version 1, got %d", job.Version)
	}
	if job.TopN != 10 {
		t.Errorf("expected default top_n 10, got %d", job.TopN)
	}

	duplicate := &models.Job{
		JobID:       jobID,
		Title:       "Duplicate",
		Description: "Duplicate job",
	}
	if err := repo.Create(ctx, duplicate); !errors.Is(err, repositories.ErrJobAlreadyExists) {
		t.Errorf("expected ErrJobAlreadyExists, got %v", err)
	}

	fetched, err := repo.GetByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if fetched.Title != job.Title {
		t.Errorf("expected title %q, got %q", job.Title, fetched.Title)
	}
	if len(fetched.Requirements.RequiredSkills) != 1 ||
		fetched.Requirements.RequiredSkills[0].Name != "go" {
		t.Errorf("requirements JSONB was not restored correctly: %+v", fetched.Requirements)
	}

	_, err = repo.GetByID(ctx, baseID+100)
	if !errors.Is(err, repositories.ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}

	second := &models.Job{
		JobID:        secondJobID,
		Title:        "Python Engineer",
		Description:  "Python backend developer",
		Requirements: requirements,
		Weights:      weights,
	}
	if err := repo.Create(ctx, second); err != nil {
		t.Fatalf("Create second job: %v", err)
	}

	status := models.JobStatusOpen
	jobs, total, err := repo.List(ctx, repositories.JobFilter{
		Status: &status,
		Limit:  500,
		Offset: 0,
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if total < 2 {
		t.Errorf("expected at least 2 open jobs, got total %d", total)
	}

	foundFirst, foundSecond := false, false
	for _, item := range jobs {
		if item.JobID == jobID {
			foundFirst = true
		}
		if item.JobID == secondJobID {
			foundSecond = true
		}
	}
	if !foundFirst || !foundSecond {
		t.Error("List did not return both created jobs")
	}

	updated, rescoring, err := repo.Update(ctx, jobID, repositories.JobPatch{
		Title: repositories.Field[string]{
			Set:   true,
			Value: "Senior Backend Engineer",
		},
	})
	if err != nil {
		t.Fatalf("metadata Update: %v", err)
	}
	if rescoring {
		t.Error("metadata-only update must not request rescoring")
	}
	if updated.Version != 1 {
		t.Errorf("metadata update changed version: got %d", updated.Version)
	}

	newDescription := "Go backend developer with distributed systems experience"
	updated, rescoring, err = repo.Update(ctx, jobID, repositories.JobPatch{
		Description: repositories.Field[string]{
			Set:   true,
			Value: newDescription,
		},
	})
	if err != nil {
		t.Fatalf("scoring Update: %v", err)
	}
	if !rescoring {
		t.Error("scoring update must request rescoring")
	}
	if updated.Version != 2 {
		t.Errorf("expected version 2, got %d", updated.Version)
	}

	updated, rescoring, err = repo.Update(ctx, jobID, repositories.JobPatch{
		Location: repositories.Field[*string]{
			Set:   true,
			Value: nil,
		},
	})
	if err != nil {
		t.Fatalf("null Location Update: %v", err)
	}
	if updated.Location != nil {
		t.Errorf("expected nil location, got %v", *updated.Location)
	}
	if rescoring || updated.Version != 2 {
		t.Error("clearing location must not trigger rescoring or increment version")
	}

	if err := repo.Close(ctx, jobID); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := repo.Close(ctx, jobID); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}

	closedJob, err := repo.GetByID(ctx, jobID)
	if err != nil {
		t.Fatalf("GetByID after Close: %v", err)
	}
	if closedJob.Status != models.JobStatusClosed {
		t.Errorf("expected CLOSED status, got %q", closedJob.Status)
	}

	if err := repo.Close(ctx, baseID+200); !errors.Is(err, repositories.ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound from Close, got %v", err)
	}

	applicationID := fmt.Sprintf("integration-%d", jobID)
	email := fmt.Sprintf("candidate-%d@example.com", jobID)

	_, err = pool.Exec(ctx, `INSERT INTO applications (application_id, job_id, name, email,cv_text, cv_sha256, applied_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		applicationID,
		jobID,
		"Integration Candidate",
		email,
		"Go developer",
		"0123456789012345678901234567890123456789012345678901234567890123",
		time.Now().UTC(),
	)
	if err != nil {
		t.Fatalf("insert test application: %v", err)
	}

	_, err = pool.Exec(ctx, `INSERT INTO job_changes (job_id, seq, type, payload)VALUES ($1, $2, $3, $4::jsonb)`,
		jobID,
		1,
		string(models.ChangeJobUpdated),
		`{"test":true}`,
	)
	if err != nil {
		t.Fatalf("insert test job change: %v", err)
	}

	deletedApplications, err := repo.Delete(ctx, jobID)
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if deletedApplications != 1 {
		t.Errorf("expected 1 deleted application, got %d", deletedApplications)
	}

	var applicationCount int
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM applications WHERE job_id = $1`, jobID).Scan(&applicationCount)

	if err != nil {
		t.Fatalf("check application deletion: %v", err)
	}
	if applicationCount != 0 {
		t.Errorf("expected 0 remaining applications, got %d", applicationCount)
	}

	var changeCount int
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_changes WHERE job_id = $1`, jobID).Scan(&changeCount)
	if err != nil {
		t.Fatalf("check job_changes deletion: %v", err)
	}
	if changeCount != 0 {
		t.Errorf("expected 0 remaining job changes, got %d", changeCount)
	}

	_, err = repo.Delete(ctx, baseID+300)
	if !errors.Is(err, repositories.ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound from Delete, got %v", err)
	}
}
